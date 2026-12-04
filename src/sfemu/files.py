"""File formats, and staged files read as rows.

A staged file is read here, in Python, and not by DuckDB: DuckDB has no access
to files at all (see ``sfemu.engine``), and the rules are Snowflake's, not
DuckDB's. What comes out is plain: the fields of a CSV record as text, or one
JSON value per record for the semi-structured formats. Turning text into the
type of a column is left to the same conversions every other statement uses.
"""

from __future__ import annotations

import base64
import bz2
import datetime as dt
import decimal
import gzip
import io
import json
import re
import zlib
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from sfemu import errors, variant

CSV = "CSV"
JSON = "JSON"
PARQUET = "PARQUET"

# The options of each type and their defaults, as in Snowflake's documentation.
_COMMON = {"TYPE": CSV, "COMPRESSION": "AUTO", "TRIM_SPACE": False, "NULL_IF": None}
DEFAULTS: dict[str, dict[str, Any]] = {
    CSV: {
        **_COMMON,
        "RECORD_DELIMITER": "\n",
        "FIELD_DELIMITER": ",",
        "MULTI_LINE": True,
        "FILE_EXTENSION": None,
        "PARSE_HEADER": False,
        "SKIP_HEADER": 0,
        "SKIP_BLANK_LINES": False,
        "DATE_FORMAT": "AUTO",
        "TIME_FORMAT": "AUTO",
        "TIMESTAMP_FORMAT": "AUTO",
        "BINARY_FORMAT": "HEX",
        "ESCAPE": "NONE",
        "ESCAPE_UNENCLOSED_FIELD": "\\",
        "FIELD_OPTIONALLY_ENCLOSED_BY": "NONE",
        "NULL_IF": ["\\N"],
        "ERROR_ON_COLUMN_COUNT_MISMATCH": True,
        "REPLACE_INVALID_CHARACTERS": False,
        "EMPTY_FIELD_AS_NULL": True,
        "SKIP_BYTE_ORDER_MARK": True,
        "ENCODING": "UTF8",
    },
    JSON: {
        **_COMMON,
        "TYPE": JSON,
        "NULL_IF": [],
        "DATE_FORMAT": "AUTO",
        "TIME_FORMAT": "AUTO",
        "TIMESTAMP_FORMAT": "AUTO",
        "BINARY_FORMAT": "HEX",
        "FILE_EXTENSION": None,
        "ENABLE_OCTAL": False,
        "ALLOW_DUPLICATE": False,
        "STRIP_OUTER_ARRAY": False,
        "STRIP_NULL_VALUES": False,
        "REPLACE_INVALID_CHARACTERS": False,
        "IGNORE_UTF8_ERRORS": False,
        "SKIP_BYTE_ORDER_MARK": True,
        "MULTI_LINE": True,
    },
    PARQUET: {
        **_COMMON,
        "TYPE": PARQUET,
        "NULL_IF": [],
        "BINARY_AS_TEXT": True,
        "USE_LOGICAL_TYPE": True,
        "USE_VECTORIZED_SCANNER": False,
        "REPLACE_INVALID_CHARACTERS": False,
        "SNAPPY_COMPRESSION": True,
    },
}
# Options that say how a file is written; they change nothing about reading one.
_IGNORED = {"FORMAT_NAME", "COMMENT"}

_OCTAL = re.compile(r"\\([0-7]{3})")
_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "f": "\f", "b": "\b", "0": "\0", "\\": "\\"}
_EXTENSIONS = {
    ".gz": "GZIP",
    ".bz2": "BZ2",
    ".zst": "ZSTD",
    ".br": "BROTLI",
    ".deflate": "DEFLATE",
    ".raw_deflate": "RAW_DEFLATE",
}
_ENCODINGS = {"UTF8": "utf-8", "UTF-8": "utf-8", "ISO-8859-1": "latin-1", "LATIN1": "latin-1"}


@dataclass
class FileFormat:
    """A named file format: what CREATE FILE FORMAT made."""

    options: dict[str, Any]
    created: dt.datetime
    temporary: bool = False
    comment: str | None = None


@dataclass
class Records:
    """The records of one file.

    ``rows`` holds the fields of each record: text for CSV, and for the other
    formats one field, a JSON value in the form variants are stored in.
    """

    rows: list[list[str | None]]
    variant: bool = False
    # The names of the columns, where the file itself tells them.
    header: list[str] = field(default_factory=list)


def bad_option(detail: str) -> errors.SnowflakeError:
    return errors.SnowflakeError("002134", "42601", f"SQL compilation error:\n{detail}")


def _special(value: Any) -> Any:
    """A delimiter as written in a statement: ``'\\t'``, ``'0x09'``, ``'\\011'`` or NONE."""
    if not isinstance(value, str):
        return value
    if re.fullmatch(r"0x(?:[0-9A-Fa-f]{2})+", value):
        return bytes.fromhex(value[2:]).decode("latin-1")
    value = _OCTAL.sub(lambda found: chr(int(found.group(1), 8)), value)
    return re.sub(r"\\(.)", lambda found: _ESCAPES.get(found.group(1), found.group(1)), value)


_DELIMITERS = ("RECORD_DELIMITER", "FIELD_DELIMITER", "ESCAPE", "ESCAPE_UNENCLOSED_FIELD")


def resolve(given: dict[str, Any]) -> dict[str, Any]:
    """The full set of a format's options: those given over the defaults of its type."""
    kind = str(given.get("TYPE") or CSV).upper()
    if kind not in DEFAULTS:
        raise errors.unsupported(f"file format type {kind}")
    options = dict(DEFAULTS[kind])
    for name, value in given.items():
        if name in _IGNORED:
            continue
        if name not in options:
            raise bad_option(f"invalid parameter '{name}' for a file format of type {kind}")
        options[name] = value
    options["TYPE"] = kind
    for name in _DELIMITERS:
        if name in options:
            options[name] = _special(options[name])
    enclosed = options.get("FIELD_OPTIONALLY_ENCLOSED_BY")
    if enclosed is not None:
        options["FIELD_OPTIONALLY_ENCLOSED_BY"] = _special(enclosed)
    null_if = options.get("NULL_IF")
    if isinstance(null_if, str):
        null_if = [null_if]
    options["NULL_IF"] = [str(item) for item in null_if or []]
    for name in ("FIELD_OPTIONALLY_ENCLOSED_BY", "ESCAPE", "ESCAPE_UNENCLOSED_FIELD"):
        if str(options.get(name, "")).upper() == "NONE":
            options[name] = None
    return options


def _decompress(name: str, data: bytes, compression: str) -> bytes:
    compression = str(compression).upper()
    if compression == "AUTO":
        suffix = next((s for s in _EXTENSIONS if name.lower().endswith(s)), None)
        compression = _EXTENSIONS[suffix] if suffix else "NONE"
        if compression == "NONE" and data[:2] == b"\x1f\x8b":
            compression = "GZIP"
    try:
        if compression == "NONE":
            return data
        if compression == "GZIP":
            return gzip.decompress(data)
        if compression == "BZ2":
            return bz2.decompress(data)
        if compression in ("DEFLATE", "RAW_DEFLATE"):
            return zlib.decompress(data, -15 if compression == "RAW_DEFLATE" else 15)
        if compression in ("ZSTD", "BROTLI"):
            codec = "zstd" if compression == "ZSTD" else "brotli"
            return pa.CompressedInputStream(pa.BufferReader(data), codec).read()
    except (OSError, EOFError, zlib.error, pa.ArrowException) as exc:
        raise ValueError(f"the file is not {compression} data: {exc}") from exc
    raise errors.unsupported(f"file compression {compression}")


def read(name: str, data: bytes, options: dict[str, Any]) -> Records:
    """The records of a staged file under a resolved format; ValueError if it cannot be read."""
    kind = options["TYPE"]
    if kind == PARQUET:
        return _parquet(data, options)
    data = _decompress(name, data, options["COMPRESSION"])
    if options.get("SKIP_BYTE_ORDER_MARK", True) and data[:3] == b"\xef\xbb\xbf":
        data = data[3:]
    encoding = _ENCODINGS.get(str(options.get("ENCODING", "UTF8")).upper())
    if encoding is None:
        raise errors.unsupported(f"file encoding {options.get('ENCODING')}")
    lenient = options.get("REPLACE_INVALID_CHARACTERS") or options.get("IGNORE_UTF8_ERRORS")
    text = data.decode(encoding, errors="replace" if lenient else "strict")
    return _csv(text, options) if kind == CSV else _json(text, options)


# CSV -------------------------------------------------------------------------


def _csv(text: str, options: dict[str, Any]) -> Records:
    records = _split(text, options)
    if options["SKIP_BLANK_LINES"]:
        records = [record for record in records if record != [("", False)]]
    header: list[str] = []
    skip = int(options["SKIP_HEADER"] or 0)
    if options["PARSE_HEADER"]:
        if skip:
            raise bad_option("PARSE_HEADER and SKIP_HEADER cannot be used together")
        header = [raw for raw, _ in records[0]] if records else []
        skip = 1
    null_if = set(options["NULL_IF"])
    trim, empty_is_null = options["TRIM_SPACE"], options["EMPTY_FIELD_AS_NULL"]
    escape = options["ESCAPE_UNENCLOSED_FIELD"]
    rows: list[list[str | None]] = []
    for record in records[skip:]:
        row: list[str | None] = []
        for raw, enclosed in record:
            value: str | None = raw.strip() if trim and not enclosed else raw
            if value in null_if or (value == "" and empty_is_null and not enclosed):
                value = None
            elif escape and not enclosed and escape in value:
                value = _unescape(value, escape)
            row.append(value)
        rows.append(row)
    return Records(rows, header=header)


def _unescape(value: str, escape: str) -> str:
    out, i = [], 0
    while i < len(value):
        if value[i] == escape and i + 1 < len(value):
            out.append(_ESCAPES.get(value[i + 1], value[i + 1]))
            i += 2
        else:
            out.append(value[i])
            i += 1
    return "".join(out)


def _split(text: str, options: dict[str, Any]) -> list[list[tuple[str, bool]]]:
    """Cut a CSV text into records of (field, whether it was enclosed)."""
    record_end, field_end = options["RECORD_DELIMITER"], options["FIELD_DELIMITER"]
    quote = options["FIELD_OPTIONALLY_ENCLOSED_BY"]
    escape, escape_enclosed = options["ESCAPE_UNENCLOSED_FIELD"], options["ESCAPE"]
    if not record_end or not field_end:
        raise bad_option("a CSV file format needs a record delimiter and a field delimiter")
    # The default record delimiter also ends a record written with CR LF.
    carriage = record_end == "\n"
    plain = (quote is None or quote not in text) and (escape is None or escape not in text)
    if plain:
        lines = text.split(record_end)
        if lines and lines[-1] == "":
            lines.pop()
        if carriage:
            lines = [line[:-1] if line.endswith("\r") else line for line in lines]
        return [[(item, False) for item in line.split(field_end)] for line in lines]
    records: list[list[tuple[str, bool]]] = []
    fields: list[tuple[str, bool]] = []
    current: list[str] = []
    enclosed = False  # whether the field being read began with the quote
    i, size = 0, len(text)
    while i < size:
        char = text[i]
        if quote and char == quote and not current and not enclosed:
            # An enclosed field: read to the closing quote.
            enclosed, i = True, i + 1
            while i < size:
                char = text[i]
                if escape_enclosed and char == escape_enclosed and i + 1 < size:
                    current.append(_ESCAPES.get(text[i + 1], text[i + 1]))
                    i += 2
                elif char == quote:
                    if text[i + 1 : i + 2] == quote:
                        current.append(quote)
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    current.append(char)
                    i += 1
            continue
        if escape and char == escape and not enclosed and i + 1 < size:
            # Kept as written: whether it is NULL is decided on the raw field.
            current.append(text[i : i + 2])
            i += 2
            continue
        if text.startswith(field_end, i):
            fields.append(("".join(current), enclosed))
            current, enclosed, i = [], False, i + len(field_end)
            continue
        if text.startswith(record_end, i):
            value = "".join(current)
            if carriage and not enclosed and value.endswith("\r"):
                value = value[:-1]
            fields.append((value, enclosed))
            records.append(fields)
            fields, current, enclosed, i = [], [], False, i + len(record_end)
            continue
        if carriage and enclosed and char == "\r":
            i += 1  # the CR of a CR LF after the closing quote
            continue
        current.append(char)
        i += 1
    if current or fields or enclosed:
        fields.append(("".join(current), enclosed))
        records.append(fields)
    return records


# JSON ------------------------------------------------------------------------


def _json(text: str, options: dict[str, Any]) -> Records:
    decoder = json.JSONDecoder()
    values: list[Any] = []
    i, size = 0, len(text)
    while True:
        while i < size and text[i].isspace():
            i += 1
        if i >= size:
            break
        try:
            _, end = decoder.raw_decode(text, i)
            value = variant._load(text[i:end])
        except (ValueError, RecursionError) as exc:
            raise ValueError(f"Error parsing JSON: {exc}") from None
        i = end
        if options["STRIP_OUTER_ARRAY"] and isinstance(value, list):
            values.extend(value)
        else:
            values.append(value)
    null_if = set(options["NULL_IF"])
    strip = options["STRIP_NULL_VALUES"]
    rows = [[variant._dump(_cleaned(value, null_if, strip), None)] for value in values]
    return Records(rows, variant=True)


def _cleaned(value: Any, null_if: set[str], strip: bool) -> Any:
    if isinstance(value, dict):
        items = {key: _cleaned(item, null_if, strip) for key, item in value.items()}
        return {k: v for k, v in items.items() if not (strip and v is None)}
    if isinstance(value, list):
        return [_cleaned(item, null_if, strip) for item in value]
    if isinstance(value, str) and not isinstance(value, variant._Number) and value in null_if:
        return None
    return value


# Parquet ---------------------------------------------------------------------


def _parquet(data: bytes, options: dict[str, Any]) -> Records:
    try:
        table = pq.read_table(io.BytesIO(data))
    except (pa.ArrowException, OSError) as exc:
        raise ValueError(f"the file is not Parquet: {exc}") from exc
    as_text = options.get("BINARY_AS_TEXT", True)
    rows = [
        [variant._dump({k: _plain(v, as_text) for k, v in row.items() if v is not None}, None)]
        for row in table.to_pylist()
    ]
    return Records(rows, variant=True, header=list(table.column_names))


def _plain(value: Any, binary_as_text: bool) -> Any:
    """A Parquet value as the JSON value Snowflake reads it as."""
    if value is None or isinstance(value, bool | str):
        return value
    if isinstance(value, int):
        return variant._Number(str(value))
    if isinstance(value, decimal.Decimal):
        return variant._decimal(format(value, "f"))
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return str(value)
        return variant._decimal(repr(value))
    if isinstance(value, dt.datetime):
        text = value.replace(tzinfo=None).isoformat(sep=" ", timespec="milliseconds")
        if value.tzinfo is not None:
            offset = value.strftime("%z")
            text += f" {offset[:3]}:{offset[3:]}" if offset else ""
        return text
    if isinstance(value, dt.date | dt.time):
        return value.isoformat()
    if isinstance(value, bytes):
        if binary_as_text:
            try:
                return value.decode("utf-8")
            except UnicodeDecodeError:
                pass
        return base64.b16encode(value).decode()
    if isinstance(value, dict):
        return {str(k): _plain(v, binary_as_text) for k, v in value.items()}
    if isinstance(value, list | tuple):
        # A Parquet MAP comes back as a list of (key, value) pairs.
        if value and all(isinstance(item, tuple) and len(item) == 2 for item in value):
            return {str(k): _plain(v, binary_as_text) for k, v in value}
        return [_plain(item, binary_as_text) for item in value]
    return str(value)


def schema(name: str, data: bytes, options: dict[str, Any]) -> list[tuple[str, str, bool]]:
    """The columns of a staged file as INFER_SCHEMA tells them: (name, type, nullable)."""
    if options["TYPE"] == PARQUET:
        try:
            described = pq.read_schema(io.BytesIO(data))
        except (pa.ArrowException, OSError) as exc:
            raise ValueError(f"the file is not Parquet: {exc}") from exc
        return [(found.name, _column_type(found.type), found.nullable) for found in described]
    if options["TYPE"] == CSV and options["PARSE_HEADER"]:
        return [(column, "TEXT", True) for column in read(name, data, options).header]
    raise errors.unsupported(
        "INFER_SCHEMA of anything but Parquet files and CSV files with PARSE_HEADER"
    )


def _column_type(kind: pa.DataType) -> str:
    """The Snowflake type INFER_SCHEMA gives a Parquet column."""
    if pa.types.is_boolean(kind):
        return "BOOLEAN"
    if pa.types.is_integer(kind):
        return "NUMBER(38, 0)"
    if pa.types.is_decimal(kind):
        return f"NUMBER({kind.precision}, {kind.scale})"
    if pa.types.is_floating(kind):
        return "REAL"
    if pa.types.is_timestamp(kind):
        return "TIMESTAMP_NTZ" if kind.tz is None else "TIMESTAMP_LTZ"
    if pa.types.is_date(kind):
        return "DATE"
    if pa.types.is_time(kind):
        return "TIME"
    if pa.types.is_binary(kind) or pa.types.is_large_binary(kind):
        return "BINARY"
    if pa.types.is_string(kind) or pa.types.is_large_string(kind):
        return "TEXT"
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return "ARRAY"
    if pa.types.is_struct(kind) or pa.types.is_map(kind):
        return "OBJECT"
    return "VARIANT"


class FileFormats:
    """The named file formats, by (database, schema, name)."""

    def __init__(self) -> None:
        self._known: dict[tuple[str, str, str], FileFormat] = {}

    def create(self, key: tuple[str, str, str], options: dict[str, Any], **given: Any) -> None:
        resolve(options)  # refuse what cannot be read back before it is kept
        created = dt.datetime.now(dt.UTC).replace(microsecond=0)
        self._known[key] = FileFormat(options, created, **given)

    def get(self, key: tuple[str, str, str]) -> FileFormat | None:
        return self._known.get(key)

    def drop(self, key: tuple[str, str, str]) -> None:
        self._known.pop(key, None)

    def drop_namespace(self, database: str, schema: str | None = None) -> None:
        for key in list(self._known):
            if key[0] == database and schema in (None, key[1]):
                del self._known[key]

    def listed(self, database: str | None, schema: str | None) -> list[tuple[Any, FileFormat]]:
        return sorted(
            (key, found)
            for key, found in self._known.items()
            if database in (None, key[0]) and schema in (None, key[1])
        )
