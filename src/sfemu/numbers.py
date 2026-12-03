"""Snowflake's numeric format models: ``TO_CHAR(n, '999,990.00')`` and back.

A model is read once into a :class:`Model`. Printing and parsing a value with
it are Python functions DuckDB calls per row, registered in ``memory.main``
next to the macros of :mod:`sfemu.variant`.

What is modelled: the fixed-position elements ``9 0 . D , G $ S MI B X``, the
exponents ``EE`` to ``EEEEEEE`` and ``%``, with ``FM`` and literals around the
number, alternatives for parsing (``|``), and the text-minimal ``TM``, ``TM9``
and ``TME``. ``FX`` and the parameters of ``TM9(...)`` are not; :func:`model`
raises ``ValueError`` for them, which the statement rewriter turns into an
unsupported-feature error before any row is read.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from functools import lru_cache

import duckdb

from sfemu.variant import SCHEMA

# Characters that stand for themselves wherever they are in a model.
_PLAIN = set(";:-=/() ")


@dataclass(frozen=True)
class Model:
    before: str = ""  # literal text around the number
    after: str = ""
    minimal: str = ""  # TM, TM9 or TME, in the case they were written in
    integer: str = ""  # the elements left of the decimal point: 9, 0, X, x and ,
    fraction: str = ""  # those right of it: 9 and 0
    point: bool = False
    dollar: bool = False
    blank_zero: bool = False  # B
    compact: bool = False  # FM
    sign: str = ""  # S or MI
    sign_last: bool = False
    exponent: str = ""  # EE to EEEEEEE, in the case it was written in
    percent: bool = False  # the number is shown multiplied by 100
    alternatives: tuple[Model, ...] = field(default=())

    @property
    def hexadecimal(self) -> bool:
        return "X" in self.integer.upper()


@lru_cache(maxsize=256)
def model(text: str) -> Model:
    """Read a format model; ValueError if it is not one, or not one modelled here."""
    if "|" in text and '"' not in text:
        first, *rest = (model(part) for part in text.split("|"))
        return Model(**{**first.__dict__, "alternatives": tuple(rest)})
    found: dict = {"before": "", "after": "", "integer": "", "fraction": ""}
    position, upper = 0, text.upper()
    started = ended = False  # into the number, and past it

    def literal(chunk: str) -> None:
        nonlocal ended
        if started:
            ended = True
        found["after" if started else "before"] += chunk

    def element() -> None:
        nonlocal started
        if ended:
            raise ValueError(f"a literal inside the number in format '{text}'")
        started = True

    while position < len(text):
        rest, char = upper[position:], text[position]
        if char == '"':
            end = text.find('"', position + 1)
            end = len(text) if end < 0 else end
            literal(text[position + 1 : end])
            position = end + 1
        elif rest.startswith("FM"):
            found["compact"] = not found.get("compact", False)
            position += 2
        elif rest.startswith(("TM9", "TME", "TM")):
            name = next(n for n in ("TM9", "TME", "TM") if rest.startswith(n))
            if found.get("minimal") or found["integer"] or rest[len(name) : len(name) + 1] == "(":
                raise ValueError(f"format '{text}'")
            element()
            found["minimal"] = text[position : position + len(name)]
            position += len(name)
        elif rest.startswith("EE"):
            length = len(rest) - len(rest.lstrip("E"))
            if length > 7 or found.get("exponent") or not started or found.get("minimal"):
                raise ValueError(f"format '{text}'")
            found["exponent"] = text[position : position + length]
            ended = True  # no digit follows the exponent
            position += length
        elif char == "%":
            if found.get("percent"):
                raise ValueError(f"format '{text}'")
            found["percent"] = True
            literal(char)
            position += 1
        elif rest.startswith("MI") or char in "Ss":
            if found.get("sign"):
                raise ValueError(f"two signs in format '{text}'")
            found["sign"] = "MI" if rest.startswith("MI") else "S"
            found["sign_last"] = started
            started = True
            position += len(found["sign"])
        elif char in "90Xx":
            element()
            found["fraction" if found.get("point") else "integer"] += char
            position += 1
        elif char in ",Gg" and found["integer"] and not found.get("point"):
            element()
            found["integer"] += ","
            position += 1
        elif char in ".Dd" and (found["integer"] or upper[position + 1 : position + 2] in "90"):
            if found.get("point"):
                raise ValueError(f"two decimal points in format '{text}'")
            element()
            found["point"] = True
            position += 1
        elif char == "$":
            found["dollar"] = True
            position += 1
        elif char in "Bb":
            found["blank_zero"] = True
            position += 1
        elif char in _PLAIN or char in ".,":
            literal(char)
            position += 1
        else:
            raise ValueError(f"format '{text}'")
    result = Model(**found)
    if not result.minimal and not any(c in "90Xx" for c in result.integer + result.fraction):
        raise ValueError(f"no digits in format '{text}'")
    if result.hexadecimal and (result.fraction or result.point or "9" in result.integer):
        raise ValueError(f"format '{text}'")
    if result.hexadecimal and result.exponent:
        raise ValueError(f"format '{text}'")
    if result.minimal and (result.fraction or result.point):
        raise ValueError(f"format '{text}'")
    return result


def is_model(text: str) -> bool:
    try:
        model(text)
    except ValueError:
        return False
    return True


# Printing ----------------------------------------------------------------------


def to_text(value: str, pattern: str) -> str:
    """A number, given as its text, printed by a format model."""
    spec = model(pattern)
    number = Decimal(value)
    if spec.percent:
        # 0.25 is 25%, not 25.00%.
        number = Decimal(format((number * 100).normalize(), "f"))
    if spec.minimal:
        return spec.before + _signed_minimal(number, spec) + spec.after
    body = _hexadecimal(number, spec) if spec.hexadecimal else _fixed(number, spec)
    return spec.before + (body.strip(" ") if spec.compact else body) + spec.after


def _minimal(number: Decimal, name: str) -> str:
    positional = format(number, "f")
    if name.upper() == "TM9":
        return positional
    sign, digits, exponent = number.normalize().as_tuple()
    text = "".join(map(str, digits))
    letter = "E" if name[0] == "T" else "e"
    power = exponent + len(text) - 1 if number else 0
    mantissa = text[0] + ("." + text[1:] if len(text) > 1 else "")
    scientific = f"{'-' if sign else ''}{mantissa}{letter}{power}"
    if name.upper() == "TME":
        return scientific
    return positional if len(positional) <= len(scientific) else scientific


def _signed_minimal(number: Decimal, spec: Model) -> str:
    """A text-minimal number with the ``$``, ``B``, ``S`` and ``MI`` it may have."""
    if spec.blank_zero and not number:
        return " "
    body = ("$" if spec.dollar else "") + _minimal(abs(number), spec.minimal)
    minus = "-" if number < 0 else ""
    if not spec.sign:
        return minus + body
    mark = minus or ("+" if spec.sign == "S" else " ")
    return body + mark if spec.sign_last else mark + body


def _exponent(power: int, element: str) -> str:
    """The exponent as an element prints it: E3 for EE, E+03 for EEEE."""
    letter = element[0]
    if len(element) == 2:
        return f"{letter}{power}"
    digits = str(abs(power)).rjust(len(element) - 2, "0")
    if len(digits) > len(element) - 2:
        digits = "#" * (len(element) - 2)
    return f"{letter}{'-' if power < 0 else '+'}{digits}"


def _fixed(number: Decimal, spec: Model) -> str:
    places = len(spec.fraction)
    unit = Decimal(1).scaleb(-places)
    suffix = ""
    if spec.exponent:
        # One digit before the point, the rest of the size in the exponent.
        power = number.adjusted() if number else 0
        if abs(number.scaleb(-power)).quantize(unit, rounding=ROUND_HALF_UP) >= 10:
            power += 1  # 9.996 rounds up to 10.00
        number = number.scaleb(-power)
        suffix = _exponent(power, spec.exponent)
    rounded = abs(number).quantize(unit, rounding=ROUND_HALF_UP)
    whole, _, part = format(rounded, "f").partition(".")
    negative = number < 0 and rounded != 0
    positions = [c for c in spec.integer if c != ","]
    overflow = len(whole) > len(positions)
    if whole == "0" and (spec.blank_zero or not positions):
        whole = ""  # B, or no place for it: .5
    # Digits go in from the right; to their left, zeros from the first 0 element on.
    digits = list(whole.rjust(len(positions)))
    forced = spec.integer.replace(",", "").find("0")
    out, seen, index = [], False, 0
    for char in spec.integer:
        if char == ",":
            out.append("," if seen else " ")
            continue
        digit = digits[index]
        if overflow:
            digit = "#"
        elif digit == " " and 0 <= forced <= index:
            digit = "0"
        seen = seen or digit != " "
        out.append(digit)
        index += 1
    body = "".join(out).lstrip(" ")
    if spec.point or spec.fraction:
        # Zeros that end the fraction are blanks, up to the last 0 element.
        kept = max(spec.fraction.rfind("0") + 1, len(part.rstrip("0")))
        tail = "#" * places if overflow else part[:kept].ljust(places)
        if suffix:
            # No blanks between the digits and the exponent, and no point left alone.
            tail = tail.rstrip(" ")
        body += "." + tail if tail or not suffix else ""
    body += suffix
    lead = "$" if spec.dollar else ""
    width = len(spec.integer) + len(lead) + len(suffix)
    if spec.point or spec.fraction:
        width += 1 + places
    minus = "-" if negative else ""
    if not spec.sign:
        # A place for the sign is kept before the first digit.
        return (minus + lead + body).rjust(width + 1)
    mark = minus or ("+" if spec.sign == "S" else " ")
    if spec.sign_last:
        return (lead + body).rjust(width) + mark
    if spec.sign == "S":
        return (mark + lead + body).rjust(width + 1)
    return mark + (lead + body).rjust(width)  # MI stays where it was written


def _hexadecimal(number: Decimal, spec: Model) -> str:
    value = int(number.quantize(Decimal(1), rounding=ROUND_HALF_UP))
    width = len(spec.integer)
    if value < 0 and not spec.sign:
        value += 16**width  # as an unsigned number of this many digits
    digits = format(abs(value), "X")
    if len(digits) > width or value < 0 and not spec.sign:
        digits = "#" * width
    forced = spec.integer.upper().find("0")
    padded = digits.rjust(width)
    body = "".join(
        "0" if char == " " and 0 <= forced <= index else char for index, char in enumerate(padded)
    )
    if "x" in spec.integer:
        body = body.lower()
    if not spec.sign:
        return body
    mark = "-" if number < 0 else ("+" if spec.sign == "S" else " ")
    return body + mark if spec.sign_last else mark + body


# Parsing -----------------------------------------------------------------------


def to_number(text: str, pattern: str) -> str:
    """Text read by a format model, as a number DuckDB can cast; ValueError if it does not fit."""
    spec = model(pattern)
    for candidate in (spec, *spec.alternatives):
        found = _parse(text, candidate)
        if found is not None and candidate.percent:
            return format(Decimal(found) / 100, "f")
        if found is not None:
            return found
    raise ValueError(f"Numeric value '{text}' is not recognized")


def _parse(text: str, spec: Model) -> str | None:
    rest = text.strip()
    if not rest.startswith(spec.before.strip()) or not rest.endswith(spec.after.strip()):
        return None
    rest = rest[len(spec.before.strip()) : len(rest) - len(spec.after.strip())].strip()
    sign = ""
    if spec.sign_last and rest[-1:] in ("-", "+"):
        sign, rest = rest[-1], rest[:-1].rstrip()
    elif not spec.sign_last and rest[:1] in ("-", "+"):
        sign, rest = rest[0], rest[1:].lstrip()
    if spec.dollar:
        if not rest.startswith("$"):
            return None
        rest = rest[1:]
    minus = "-" if sign == "-" else ""
    if spec.minimal:
        # TM9 reads no exponent and TME nothing but one; TM reads both.
        scientific = "E" in rest.upper()
        if spec.minimal.upper() != "TM" and scientific != (spec.minimal.upper() == "TME"):
            return None
        if not re.fullmatch(r"[0-9]*\.?[0-9]*([Ee][+-]?[0-9]+)?", rest):
            return None
        try:
            return minus + format(Decimal(rest), "f")
        except InvalidOperation:
            return None
    power = 0
    if spec.exponent:
        # Whatever the element, an exponent of one to three digits is read.
        rest, letter, written = rest.upper().partition("E")
        if letter and not re.fullmatch(r"[+-]?[0-9]{1,3}", written):
            return None
        power = int(written) if letter else 0
    if spec.hexadecimal:
        if not re.fullmatch(r"[0-9A-Fa-f]+", rest) or len(rest) > len(spec.integer):
            return None
        return ("-" if sign == "-" else "") + str(int(rest, 16))
    match = re.fullmatch(r"([0-9,]*)(?:\.([0-9]*))?", rest)
    if match is None or not (match.group(1) or match.group(2)):
        return None
    whole, part = match.group(1), match.group(2) or ""
    places = spec.integer.replace(",", "")
    if "," in whole and not _grouped(whole, spec.integer):
        return None
    whole = whole.replace(",", "")
    # A 0 element wants its digit; a 9 element takes a missing one.
    required = len(places) - places.find("0") if "0" in places else 0
    if not required <= len(whole) <= len(places) or len(part) > len(spec.fraction):
        return None
    found = (whole or "0") + ("." + part if part else "")
    return minus + (format(Decimal(found).scaleb(power), "f") if power else found)


def _grouped(whole: str, elements: str) -> bool:
    """Whether the commas of a number are where the model has them, counted from the right."""
    expected = {i for i, char in enumerate(reversed(elements)) if char == ","}
    actual = {i for i, char in enumerate(reversed(whole)) if char == ","}
    return actual <= expected and whole[0] != ","


def install(connection: duckdb.DuckDBPyConnection) -> None:
    text = ["VARCHAR", "VARCHAR"]
    connection.create_function("sf_number_text_py", to_text, text, "VARCHAR")
    connection.create_function("sf_number_parse_py", to_number, text, "VARCHAR")
    # The TRY_ form: what does not fit is NULL.
    connection.create_function(
        "sf_try_number_parse_py", to_number, text, "VARCHAR", exception_handling="return_null"
    )
    # The rewriter calls macros by their full name; a Python function has none.
    for name in ("sf_number_text", "sf_number_parse", "sf_try_number_parse"):
        connection.execute(f"CREATE OR REPLACE MACRO {SCHEMA}.{name}(v, f) AS {name}_py(v, f)")
