"""Dates and timestamps: what Snowflake does with them that DuckDB does not.

Two things live here. The macros turn text into a timestamp the way
Snowflake's ``TO_TIMESTAMP`` does, where a string of digits is an epoch and an
offset may follow the time after a space. The format model reads Snowflake's
``'YYYY-MM-DD HH24:MI:SS'`` patterns for ``TO_CHAR``.

The statement rewriter in :mod:`sfemu.sql.dates` calls both.
"""

from __future__ import annotations

import re

import duckdb

from sfemu.variant import SCHEMA

_S = SCHEMA
_DIGITS = "regexp_full_match(trim(s), '-?[0-9]+')"
# The text when it is no number. DuckDB evaluates both branches of a CASE over
# a constant, so neither may fail on the input meant for the other.
_REST = f"CASE WHEN NOT {_DIGITS} THEN s END"
# Snowflake's default TIMESTAMP_NTZ_OUTPUT_FORMAT, as a strftime format.
NTZ_TEXT = "%Y-%m-%d %H:%M:%S.%g"

# What Snowflake's AUTO detection reads besides ISO dates, which DuckDB's own
# cast reads: the formats listed in its documentation, as strptime formats.
_RFC = "%a, %d %b %Y"
_PLAIN_FORMATS = [
    "%d-%b-%Y",
    "%m/%d/%Y",
    "%m/%d/%Y %H:%M:%S",
    "%Y-%m-%dT%H",
    "%Y-%m-%d %H",
    f"{_RFC} %H:%M:%S",
    f"{_RFC} %H:%M:%S.%n",
    f"{_RFC} %I:%M:%S %p",
    f"{_RFC} %I:%M:%S.%n %p",
]
_ZONED_FORMATS = [*(f"{text} %z" for text in _PLAIN_FORMATS[5:]), "%a %b %d %H:%M:%S %z %Y"]
_TIME_FORMATS = ["%I:%M:%S.%n %p", "%I:%M:%S %p", "%I:%M %p"]


def _list(formats: list[str]) -> str:
    return "[" + ", ".join(f"'{text}'" for text in formats) + "]"


# A timestamp without a time zone keeps the wall clock of a text with an
# offset, as DuckDB's cast does: the offset is cut before the text is parsed.
_WALL = "regexp_replace(trim(r), '\\s[+-][0-9]{4}(\\s[0-9]{4})?$', '\\1')"
# The casts are for %n, with which strptime answers in nanoseconds.
_AUTO = (
    f"CAST(try_strptime({_WALL}, {_list([*_PLAIN_FORMATS, '%a %b %d %H:%M:%S %Y'])}) AS TIMESTAMP)"
)
_AUTO_ZONED = (
    f"CAST(try_strptime(trim(r), {_list(_ZONED_FORMATS)}) AS TIMESTAMPTZ), "
    f"CAST(CAST(try_strptime(trim(r), {_list(_PLAIN_FORMATS)}) AS TIMESTAMP) AS TIMESTAMPTZ)"
)
# DuckDB's cast reads 2024/01/15 as well, which Snowflake does not: its own
# reading is for text that starts as an ISO date does.
_ISO = "CASE WHEN regexp_matches(r, '^\\s*[0-9]+-') THEN r END"


def _refusal(what: str) -> str:
    """Snowflake's error for a text that is no date, raised when the text is not NULL."""
    return f"CASE WHEN r IS NOT NULL THEN error('{what} ''' || r || ''' is not recognized') END"


# Days from the first day of the week (1 Monday to 7 Sunday) to a date.
_INTO_WEEK = "((isodow(d) - s + 7) % 7)"

# name, parameters, body. A body may use the macros defined before it.
_MACROS: list[tuple[str, str, str]] = [
    # A count of seconds since the epoch, times the factor that makes it microseconds.
    (
        "sf_from_epoch",
        "v, factor",
        "make_timestamp(CAST(CAST(v AS DECIMAL(38, 9)) * factor AS BIGINT))",
    ),
    # A number of seconds since the epoch, or of milli-, micro- or nanoseconds
    # when it is too large to be seconds: Snowflake's rule for digit strings.
    (
        "sf_epoch",
        "v",
        "make_timestamp(CASE WHEN abs(v) < 31536000000 THEN v * 1000000 "
        "WHEN abs(v) < 31536000000000 THEN v * 1000 "
        "WHEN abs(v) < 31536000000000000 THEN v ELSE v // 1000 END)",
    ),
    # '12:00:00 +0200' as DuckDB reads an offset: '12:00:00+02:00'.
    (
        "sf_offset_text",
        "s",
        "regexp_replace(regexp_replace(s, '\\s+(Z|[+-][0-9])', '\\1'), "
        "'([+-][0-9]{2})([0-9]{2})$', '\\1:\\2')",
    ),
    # Text that is no number as a timestamp: DuckDB's reading, then the other
    # formats Snowflake detects.
    (
        "sf_try_text_to_timestamp",
        "r",
        f"COALESCE(TRY_CAST({_ISO} AS TIMESTAMP), {_AUTO})",
    ),
    (
        "sf_text_to_timestamp",
        "r",
        f"COALESCE({_S}.sf_try_text_to_timestamp(r), {_refusal('Timestamp')})",
    ),
    (
        "sf_try_text_to_timestamp_ltz",
        "r",
        f"COALESCE(TRY_CAST({_S}.sf_offset_text({_ISO}) AS TIMESTAMPTZ), {_AUTO_ZONED})",
    ),
    (
        "sf_text_to_timestamp_ltz",
        "r",
        f"COALESCE({_S}.sf_try_text_to_timestamp_ltz(r), {_refusal('Timestamp')})",
    ),
    (
        "sf_try_to_time",
        "r",
        "COALESCE(TRY_CAST(r AS TIME), "
        f"CAST(try_strptime(trim(r), {_list(_TIME_FORMATS)}) AS TIME))",
    ),
    ("sf_to_time", "r", f"COALESCE({_S}.sf_try_to_time(r), {_refusal('Time')})"),
    (
        "sf_to_timestamp",
        "s",
        f"CASE WHEN {_DIGITS} THEN {_S}.sf_epoch(TRY_CAST(trim(s) AS BIGINT)) "
        f"ELSE {_S}.sf_text_to_timestamp({_REST}) END",
    ),
    (
        "sf_try_to_timestamp",
        "s",
        f"CASE WHEN {_DIGITS} THEN {_S}.sf_epoch(TRY_CAST(trim(s) AS BIGINT)) "
        f"ELSE {_S}.sf_try_text_to_timestamp({_REST}) END",
    ),
    (
        "sf_to_timestamp_ltz",
        "s",
        f"CASE WHEN {_DIGITS} THEN {_S}.sf_epoch(TRY_CAST(trim(s) AS BIGINT)) AT TIME ZONE 'UTC' "
        f"ELSE {_S}.sf_text_to_timestamp_ltz({_REST}) END",
    ),
    (
        "sf_try_to_timestamp_ltz",
        "s",
        f"CASE WHEN {_DIGITS} THEN {_S}.sf_epoch(TRY_CAST(trim(s) AS BIGINT)) AT TIME ZONE 'UTC' "
        f"ELSE {_S}.sf_try_text_to_timestamp_ltz({_REST}) END",
    ),
    # Snowflake's default TIMESTAMP_LTZ_OUTPUT_FORMAT.
    # with the offset as +HHMM; strftime's %z writes +HH or +HH:MM.
    (
        "sf_ltz_text",
        "t",
        f"strftime(t, '{NTZ_TEXT} ') || rpad(replace(strftime(t, '%z'), ':', ''), 5, '0')",
    ),
    # Weeks that start on the day s, 1 for Monday to 7 for Sunday: WEEK_START.
    ("sf_dayofweek", "d, s", f"{_INTO_WEEK} + 1"),
    ("sf_week_trunc", "d, s", f"date_trunc('day', d) - to_days(CAST({_INTO_WEEK} AS INTEGER))"),
    ("sf_week_end", "d, s", f"CAST({_S}.sf_week_trunc(d, s) + INTERVAL 6 DAY AS DATE)"),
    (
        "sf_weeks_between",
        "a, b, s",
        f"date_diff('day', {_S}.sf_week_trunc(a, s), {_S}.sf_week_trunc(b, s)) // 7",
    ),
    # A week is of the year most of its days are in, as ISO weeks are.
    ("sf_yearofweek", "d, s", f"year({_S}.sf_week_trunc(d, s) + INTERVAL 3 DAY)"),
    (
        "sf_week",
        "d, s",
        f"(dayofyear({_S}.sf_week_trunc(d, s) + INTERVAL 3 DAY) - 1) // 7 + 1",
    ),
    # WEEK_OF_YEAR_POLICY = 1: the week January 1 is in is the first, short or not.
    (
        "sf_week_of_january",
        "d, s",
        "(dayofyear(d) - 1 + (isodow(date_trunc('year', d)) - s + 7) % 7) // 7 + 1",
    ),
]


def install(connection: duckdb.DuckDBPyConnection) -> None:
    for name, parameters, body in _MACROS:
        connection.execute(f"CREATE OR REPLACE MACRO {SCHEMA}.{name}({parameters}) AS {body}")


# Format models ---------------------------------------------------------------

STRFTIME, FRACTION, ZONE = "strftime", "fraction", "zone"

# Snowflake's format elements and their strftime equals. Longer ones first:
# MMMM before MM. The names of months and days come out as Jan and Mon
# whatever the case of the element.
_ELEMENTS = [
    ("YYYY", "%Y"),
    ("MMMM", "%B"),
    ("HH24", "%H"),
    ("HH12", "%I"),
    ("MON", "%b"),
    ("YY", "%y"),
    ("MM", "%m"),
    ("DD", "%d"),
    ("DY", "%a"),
    ("AM", "%p"),
    ("PM", "%p"),
    ("MI", "%M"),
    ("SS", "%S"),
]
_ZONES = ["TZH:TZM", "TZHTZM", "TZH", "TZM"]
# Digits of the fraction of a second that strftime writes by itself: %g is
# milliseconds and %f microseconds. Nanoseconds are microseconds and zeros.
_FRACTIONS = {0: "", 3: "%g", 6: "%f", 7: "%f0", 8: "%f00", 9: "%f000"}


def parse_model(text: str) -> tuple[str, bool]:
    """A Snowflake date format as a strptime format, and whether it reads an offset."""
    parts = format_model(text)[0]
    zoned = any(part == ZONE for part, _ in parts)
    # However many digits of a second the element writes, any number of them
    # is read: nine with %n, which strptime does not take next to an offset.
    fraction = "%f" if zoned else "%n"
    pattern = ""
    for part, value in parts:
        if part == ZONE:
            pattern += "%z"
        elif part == FRACTION:
            pattern += fraction
        else:
            pattern += re.sub(r"%g|%f0*", fraction, value)
    return pattern, zoned


def format_model(text: str) -> tuple[list[tuple[str, str]], bool]:
    """A Snowflake date format as parts, and whether it has any element at all.

    A part is ``(STRFTIME, format)``, ``(FRACTION, digits)`` for the leading
    digits of the microseconds, or ``(ZONE, element)`` for a piece of the
    time zone offset. Whatever is not an element stands for itself.
    """
    parts: list[tuple[str, str]] = []
    found = False
    upper = text.upper()
    position = 0

    def plain(chunk: str) -> None:
        if parts and parts[-1][0] == STRFTIME:
            parts[-1] = (STRFTIME, parts[-1][1] + chunk)
        else:
            parts.append((STRFTIME, chunk))

    while position < len(text):
        rest = upper[position:]
        if text[position] == '"':
            end = text.find('"', position + 1)
            end = len(text) if end < 0 else end
            plain(text[position + 1 : end].replace("%", "%%"))
            position = end + 1
            continue
        zone = next((z for z in _ZONES if rest.startswith(z)), None)
        if zone is not None:
            parts.append((ZONE, zone))
            position += len(zone)
        elif rest.startswith("FF"):
            digit = rest[2:3]
            digits = int(digit) if digit.isdigit() else 9
            position += 3 if digit.isdigit() else 2
            if digits in _FRACTIONS:
                plain(_FRACTIONS[digits])
            else:
                parts.append((FRACTION, str(digits)))
        else:
            element = next((e for e in _ELEMENTS if rest.startswith(e[0])), None)
            if element is None:
                plain(text[position].replace("%", "%%"))
                position += 1
                continue
            plain(element[1])
            position += len(element[0])
        found = True
    return parts, found
