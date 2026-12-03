"""Dates, times and timestamps beyond what a query returns.

The values of the functions are covered by tests/conformance/dates.sql and
conversion.sql; this is about types, the session's time zone, text formats
and what is refused.
"""

from __future__ import annotations

import datetime as dt

import pytest
from snowflake.connector import ProgrammingError
from snowflake.connector.constants import FIELD_ID_TO_NAME

from sfemu import temporal


@pytest.fixture
def cur(conn):
    cur = conn.cursor()
    cur.execute(
        "create table e (d date, ts timestamp_ntz, tz timestamp_ltz, t time, s varchar, "
        "n number, v variant)"
    )
    cur.execute(
        "insert into e select '2024-01-31', '2024-01-31 23:59:59.5', '2024-01-31 12:00:00', "
        "'10:20:30', '2024-03-05 01:02:03', 1705314030, "
        """parse_json('{"at": "2024-05-06 07:08:09", "epoch": 1705314030}')"""
    )
    return cur


def type_names(cur) -> list[str]:
    return [FIELD_ID_TO_NAME[column.type_code] for column in cur.description]


def test_a_date_moved_by_days_stays_a_date(cur):
    cur.execute(
        "select dateadd(month, 1, d), date_trunc('month', d), d + interval '1 day', "
        "add_months(d, 1), d + 1, dateadd(hour, 1, d), d + interval '2 hours', "
        "dateadd(day, 1, ts), date_trunc('day', tz), dateadd(hour, 1, t) from e"
    )
    assert type_names(cur) == [
        *["DATE"] * 5,
        *["TIMESTAMP_NTZ"] * 3,
        "TIMESTAMP_LTZ",
        "TIME",
    ]
    assert cur.fetchone()[:6] == (
        dt.date(2024, 2, 29),
        dt.date(2024, 1, 1),
        dt.date(2024, 2, 1),
        dt.date(2024, 2, 29),
        dt.date(2024, 2, 1),
        dt.datetime(2024, 1, 31, 1),
    )


def test_the_kind_of_a_date_is_followed_through_tables_views_and_ctes(cur):
    cur.execute(
        "create table moved as select dateadd(day, 1, d) nxt, dateadd(hour, 1, d) soon from e"
    )
    cur.execute("create view seen as select date_trunc('month', nxt) month_start from moved")
    cur.execute("describe table moved")
    assert [row[1] for row in cur] == ["DATE", "TIMESTAMP_NTZ(9)"]
    cur.execute("describe view seen")
    assert [row[1] for row in cur] == ["DATE"]
    cur.execute(
        "with c as (select month_start, max(nxt) latest from seen, moved group by 1) "
        "select dateadd(year, 1, month_start), dateadd(week, 1, x.latest) from c x"
    )
    assert type_names(cur) == ["DATE", "DATE"]
    assert cur.fetchone() == (dt.date(2025, 2, 1), dt.date(2024, 2, 8))


def test_timestamps_become_text_in_snowflakes_default_formats(cur):
    cur.execute(
        "select ts::varchar, to_char(ts), 'at ' || ts, tz::varchar, to_varchar(tz), "
        "d::varchar, t::varchar from e"
    )
    assert cur.fetchone() == (
        "2024-01-31 23:59:59.500",
        "2024-01-31 23:59:59.500",
        "at 2024-01-31 23:59:59.500",
        "2024-01-31 12:00:00.000 +0000",
        "2024-01-31 12:00:00.000 +0000",
        "2024-01-31",
        "10:20:30",
    )


def test_the_session_output_formats_are_applied(cur):
    cur.execute(
        "alter session set date_output_format = 'DD/MM/YYYY', time_output_format = 'HH12:MI AM', "
        """timestamp_ntz_output_format = 'YYYY-MM-DD"T"HH24:MI:SS', """
        "timestamp_output_format = 'DD Mon YYYY HH24:MI TZH:TZM'"
    )
    query = (
        "select d::varchar, to_char(d), ts::varchar, tz::varchar, t::varchar, "
        "'at ' || ts, concat(d, '|', t), to_char(d, 'YYYY') from e"
    )
    assert cur.execute(query).fetchone() == (
        "31/01/2024",
        "31/01/2024",
        "2024-01-31T23:59:59",
        "31 Jan 2024 12:00 +00:00",  # no format of its own: the general one
        "10:20 AM",
        "at 2024-01-31T23:59:59",
        "31/01/2024|10:20 AM",
        "2024",  # a format given to TO_CHAR wins
    )
    # The values themselves reach the driver as before.
    cur.execute("select d, ts from e")
    assert cur.fetchone() == (dt.date(2024, 1, 31), dt.datetime(2024, 1, 31, 23, 59, 59, 500000))
    cur.execute("alter session unset date_output_format, timestamp_ntz_output_format")
    cur.execute("select d::varchar, ts::varchar from e")
    assert cur.fetchone() == ("2024-01-31", "2024-01-31 23:59:59.500")


def test_the_session_time_zone_decides_how_an_instant_reads(cur):
    cur.execute("alter session set timezone = 'America/New_York'")
    cur.execute(
        "select tz::varchar, to_char(tz, 'YYYY-MM-DD HH24:MI TZH:TZM'), tz::timestamp_ntz, "
        "convert_timezone('UTC', tz), convert_timezone('Europe/Oslo', ts), "
        "to_timestamp_ltz('2024-07-01 12:00:00 +0200'), '2024-07-01 12:00:00'::timestamp_ltz "
        "from e"
    )
    text, formatted, wall_clock, in_utc, in_oslo, parsed, local = cur.fetchone()
    assert (text, formatted) == ("2024-01-31 07:00:00.000 -0500", "2024-01-31 07:00 -05:00")
    assert wall_clock == dt.datetime(2024, 1, 31, 7)
    assert in_utc == dt.datetime(2024, 1, 31, 12)
    # A TIMESTAMP_NTZ is read as the session's wall clock: 23:59 in New York.
    assert in_oslo == dt.datetime(2024, 2, 1, 5, 59, 59, 500000)
    assert parsed.astimezone(dt.UTC) == dt.datetime(2024, 7, 1, 10, tzinfo=dt.UTC)
    assert local.astimezone(dt.UTC) == dt.datetime(2024, 7, 1, 16, tzinfo=dt.UTC)


@pytest.mark.parametrize("result_format", ["ARROW", "JSON"])
def test_a_timestamp_tz_is_an_instant_read_in_the_session_time_zone(cur, result_format):
    cur.execute(f"alter session set python_connector_query_result_format = '{result_format}'")
    cur.execute("create table z (id int, at timestamp_tz, seen timestamp_ltz)")
    cur.execute("insert into z select 1, '2024-01-15 12:00:00 +02:00', '2024-01-15 12:00:00'")
    cur.execute("insert into z (id, at) values (2, '2024-03-01 00:00:00 -0800'), (3, null)")
    cur.execute("update z set seen = '2024-03-01T00:00:00Z' where id = 2")
    cur.execute("describe table z")
    assert [row[1] for row in cur] == ["NUMBER(38,0)", "TIMESTAMP_TZ(9)", "TIMESTAMP_LTZ(9)"]

    cur.execute("alter session set timezone = 'Asia/Kolkata'")
    cur.execute(
        "select at, seen, dateadd(day, 1, at), at::timestamp_ltz, seen::timestamp_tz, "
        "to_timestamp_tz('2024-07-01 10:00:00 -05:00'), at::varchar from z order by id"
    )
    assert type_names(cur) == [
        "TIMESTAMP_TZ",
        "TIMESTAMP_LTZ",
        "TIMESTAMP_TZ",
        "TIMESTAMP_LTZ",
        "TIMESTAMP_TZ",
        "TIMESTAMP_TZ",
        "TEXT",
    ]
    first, second, third = cur.fetchall()
    kolkata = dt.timedelta(hours=5, minutes=30)
    # The instant is the one put in; the offset is the session's, not +02:00.
    assert first[0] == dt.datetime(2024, 1, 15, 10, tzinfo=dt.UTC)
    assert first[0].utcoffset() == kolkata
    assert first[5] == dt.datetime(2024, 7, 1, 15, tzinfo=dt.UTC)
    assert first[5].utcoffset() == kolkata
    assert first[6] == "2024-01-15 15:30:00.000 +0530"
    assert second[0] == dt.datetime(2024, 3, 1, 8, tzinfo=dt.UTC)
    assert second[1] == dt.datetime(2024, 3, 1, tzinfo=dt.UTC)
    assert third[0] is None

    cur.execute("select id from z where at >= '2024-03-01 00:00:00 -08:00' order by id")
    assert cur.fetchall() == [(2,)]
    cur.execute(
        "create table kept as select at, seen::timestamp_tz zoned, at::timestamp_ltz l from z"
    )
    cur.execute("describe table kept")
    assert [row[1] for row in cur] == ["TIMESTAMP_TZ(9)", "TIMESTAMP_TZ(9)", "TIMESTAMP_LTZ(9)"]


def test_to_timestamp_goes_by_the_type_of_its_argument(cur):
    cur.execute(
        "select to_timestamp(s), to_timestamp(n), to_timestamp(ts), to_timestamp(d), "
        "to_timestamp(v:at), to_timestamp(v:epoch), to_timestamp(n::varchar), "
        "try_to_timestamp('junk' || s), to_date(n::varchar || ''), s::timestamp, n::timestamp "
        "from e"
    )
    # A column is named after the call as it was written, not after its rewrite.
    assert cur.description[0].name == "TO_TIMESTAMP(S)"
    assert type_names(cur)[:8] == ["TIMESTAMP_NTZ"] * 8
    epoch = dt.datetime(2024, 1, 15, 10, 20, 30)
    assert cur.fetchone() == (
        dt.datetime(2024, 3, 5, 1, 2, 3),
        epoch,
        dt.datetime(2024, 1, 31, 23, 59, 59, 500000),
        dt.datetime(2024, 1, 31),
        dt.datetime(2024, 5, 6, 7, 8, 9),
        epoch,
        epoch,
        None,
        dt.date(2024, 1, 15),
        dt.datetime(2024, 3, 5, 1, 2, 3),
        epoch,
    )


def test_text_and_variants_are_read_as_dates_where_a_date_is_wanted(cur):
    cur.execute(
        "select datediff(day, d, s), dateadd(day, 1, s), year(s), last_day(s), "
        "datediff(day, v:at, s), dateadd(day, 1, v:at), date_trunc('month', '2024-01-15'), "
        "dateadd(hour, 1, '10:00:00') from e"
    )
    assert cur.fetchone() == (
        34,
        dt.datetime(2024, 3, 6, 1, 2, 3),
        2024,
        dt.date(2024, 3, 31),
        -62,
        dt.datetime(2024, 5, 7, 7, 8, 9),
        dt.datetime(2024, 1, 1),
        dt.time(11),
    )


def test_dates_arrive_through_binds(cur):
    cur.execute(
        "select dateadd(day, %s, d), datediff(day, d, %s), to_char(%s::date, 'DD.MM.YYYY') from e",
        (2, dt.date(2024, 2, 10), dt.date(2024, 2, 10)),
    )
    assert cur.fetchone() == (dt.date(2024, 2, 2), 10, "10.02.2024")


def test_a_format_may_be_literals_joined_together(cur):
    # dbt's catalog query writes its format this way.
    cur.execute(
        "select to_varchar(convert_timezone('UTC', tz), 'yyyy-mm-dd HH24:MI' || 'UTC') from e"
    )
    assert cur.fetchone() == ("2024-01-31 12:00UTC",)


@pytest.mark.parametrize(
    ("sql", "feature"),
    [
        ("select to_char(n, 'FX999') from e", "TO_CHAR with the format 'FX999'"),
        ("select to_char(d, s) from e", "TO_CHAR with a format that is not a string literal"),
        ("select to_number('12', 'TM9(6,3)')", "TO_NUMBER with the format 'TM9(6,3)'"),
        ("select to_number(s, s) from e", "TO_NUMBER with a format that is not a string literal"),
    ],
)
def test_formats_that_are_not_modelled_are_refused(cur, sql, feature):
    with pytest.raises(ProgrammingError) as caught:
        cur.execute(sql)
    assert caught.value.errno == 2
    assert feature in caught.value.msg


def test_a_format_is_read_by_the_kind_of_the_value(cur):
    # MI is a sign for a number and minutes for a time; 99 means nothing to a date.
    cur.execute(
        "select to_char(n - n - 7, 'MI99'), to_char(ts, 'MI99'), to_char(t, 'HH24MI') from e"
    )
    assert cur.fetchone() == ("- 7", "5999", "1020")
    with pytest.raises(ProgrammingError) as caught:
        cur.execute("select to_number('1,23', '9,999')")
    assert caught.value.errno == 100038
    assert "Numeric value '1,23' is not recognized" in caught.value.msg


def test_a_conversion_that_fails_is_an_error_and_its_try_form_is_null(cur):
    for sql in ("select to_timestamp('junk' || s) from e", "select ('x' || s)::timestamp from e"):
        with pytest.raises(ProgrammingError) as caught:
            cur.execute(sql)
        assert caught.value.errno == 100035
        assert "Timestamp 'junk" in caught.value.msg or "Timestamp 'x" in caught.value.msg
    with pytest.raises(ProgrammingError) as caught:
        cur.execute("select to_time('x' || s) from e")
    assert caught.value.errno == 100108
    # A date with slashes is month first; Snowflake reads no year first.
    with pytest.raises(ProgrammingError, match="Timestamp '2024/01/15' is not recognized"):
        cur.execute("select to_date('2024/01/15')")
    cur.execute(
        "select try_to_timestamp('x' || s), try_to_date('x' || s), try_to_number(s), "
        "try_cast('x' || s as timestamp), try_to_timestamp_ltz('x' || s), try_to_time('x' || s) "
        "from e"
    )
    assert cur.fetchone() == (None,) * 6


def test_text_put_into_a_column_is_read_by_the_formats_snowflake_detects(cur):
    cur.execute("create table auto (d date, ts timestamp_ntz, tz timestamp_ltz, t time)")
    cur.execute(
        "insert into auto values ('12/17/1980', '17-DEC-1980', "
        "'Thu, 21 Dec 2000 16:01:07 +0200', '04:01 PM')"
    )
    cur.execute("insert into auto (d, t) select '2/18/2008', s from (select '04:01:07 AM' s)")
    cur.execute("select d, ts, tz::timestamp_ntz, t from auto where d = '12/17/1980'")
    assert cur.fetchall() == [
        (
            dt.date(1980, 12, 17),
            dt.datetime(1980, 12, 17),
            dt.datetime(2000, 12, 21, 14, 1, 7),
            dt.time(16, 1),
        )
    ]
    cur.execute("update auto set d = '1/2/2009' where t = '04:01:07 AM'")
    cur.execute("select d from auto where t < '05:00 AM'")
    assert cur.fetchall() == [(dt.date(2009, 1, 2),)]


def test_the_session_input_formats_are_applied(cur):
    cur.execute(
        "alter session set date_input_format = 'DD/MM/YYYY', time_input_format = 'HH24.MI', "
        "timestamp_input_format = 'DD.MM.YYYY HH24:MI:SS.FF TZHTZM'"
    )
    cur.execute(
        "select to_date('05/02/2013'), '05/02/2013'::date, try_to_date('2013-02-05'), "
        "to_time('20.57'), to_timestamp_ntz('05.02.2013 10:20:30.5 +0000'), "
        "try_to_timestamp('2013-02-05 10:20:30'), to_date('2013-02-05', 'YYYY-MM-DD'), "
        "to_date('05/02/' || '2013')"
    )
    assert cur.fetchone() == (
        dt.date(2013, 2, 5),
        dt.date(2013, 2, 5),
        None,  # the format is the only one read
        dt.time(20, 57),
        dt.datetime(2013, 2, 5, 10, 20, 30, 500000),
        None,
        dt.date(2013, 2, 5),  # a format given to the function wins
        dt.date(2013, 2, 5),
    )
    cur.execute("create table fed (d date, t time)")
    cur.execute("insert into fed values ('05/02/2013', '20.57')")
    cur.execute("select d, t from fed where d = '05/02/2013'")
    assert cur.fetchall() == [(dt.date(2013, 2, 5), dt.time(20, 57))]
    with pytest.raises(ProgrammingError):
        cur.execute("select to_date('2013-02-05')")
    cur.execute("alter session unset date_input_format")
    cur.execute("select to_date('2013-02-05')")
    assert cur.fetchone() == (dt.date(2013, 2, 5),)


# The examples of "Calendar weeks and weekdays" in Snowflake's documentation.
_WEEK_DAYS = [
    "2016-12-30",
    "2016-12-31",
    "2017-01-01",
    "2017-01-02",
    "2017-01-03",
    "2017-01-04",
    "2017-01-05",
    "2017-12-30",
    "2017-12-31",
]
_MONDAYS = ["2016-12-26"] * 3 + ["2017-01-02"] * 4 + ["2017-12-25"] * 2
_SUNDAYS = ["2017-01-01"] * 3 + ["2017-01-08"] * 4 + ["2017-12-31"] * 2
_WEEKS_ON = [0, 0, 0, 1, 1, 1, 1, 52, 52]
# WEEK_START: DAYOFWEEK, DATE_TRUNC('week'), LAST_DAY(.., 'week'), DATEDIFF('week', ..).
_WEEK_STARTS = {
    0: ([5, 6, 0, 1, 2, 3, 4, 6, 0], _MONDAYS, _SUNDAYS, _WEEKS_ON),
    1: ([5, 6, 7, 1, 2, 3, 4, 6, 7], _MONDAYS, _SUNDAYS, _WEEKS_ON),
    3: (
        [3, 4, 5, 6, 7, 1, 2, 4, 5],
        ["2016-12-28"] * 5 + ["2017-01-04"] * 2 + ["2017-12-27"] * 2,
        ["2017-01-03"] * 5 + ["2017-01-10"] * 2 + ["2018-01-02"] * 2,
        [0, 0, 0, 0, 0, 1, 1, 52, 52],
    ),
}
_ISO_WEEKS = [52, 52, 52, 1, 1, 1, 1, 52, 52]
_ISO_YEARS = [2016, 2016, 2016, 2017, 2017, 2017, 2017, 2017, 2017]
# (WEEK_OF_YEAR_POLICY, WEEK_START): WEEK and YEAROFWEEK.
_WEEKS_OF_YEAR = {
    (0, 0): (_ISO_WEEKS, _ISO_YEARS),
    (0, 3): ([53, 53, 53, 53, 53, 1, 1, 52, 52], [2016] * 5 + [2017] * 4),
    (1, 1): ([53, 53, 1, 2, 2, 2, 2, 53, 53], [2016] * 2 + [2017] * 7),
    (1, 3): ([53, 53, 1, 1, 1, 2, 2, 53, 53], [2016] * 2 + [2017] * 7),
}


@pytest.fixture
def weeks(cur):
    cur.execute("create table week_examples (d date)")
    cur.execute("insert into week_examples values " + ", ".join(f"('{d}')" for d in _WEEK_DAYS))
    return cur


@pytest.mark.parametrize("start", _WEEK_STARTS)
def test_week_start_moves_the_first_day_of_the_week(weeks, start):
    weeks.execute(f"alter session set week_start = {start}")
    weeks.execute(
        "select dayofweek(d), date_trunc('week', d), last_day(d, 'week'), "
        "datediff('week', '2017-01-01', d), date_part(dow, d), "
        "date_trunc('week', d::timestamp) from week_examples order by d"
    )
    rows = weeks.fetchall()
    days, firsts, lasts, between = _WEEK_STARTS[start]
    assert [row[0] for row in rows] == days
    assert [str(row[1]) for row in rows] == firsts
    assert [str(row[2]) for row in rows] == lasts
    assert [row[3] for row in rows] == between
    assert [row[4] for row in rows] == days
    assert [str(row[5].date()) for row in rows] == firsts
    assert type_names(weeks)[1:3] == ["DATE", "DATE"]


@pytest.mark.parametrize(("policy", "start"), _WEEKS_OF_YEAR)
def test_the_week_of_the_year_goes_by_the_policy_and_the_first_day(weeks, policy, start):
    weeks.execute(f"alter session set week_of_year_policy = {policy}, week_start = {start}")
    weeks.execute(
        "select week(d), weekiso(d), yearofweek(d), yearofweekiso(d), weekofyear(d), "
        "date_part(week, d), extract(yearofweek from d) from week_examples order by d"
    )
    rows = weeks.fetchall()
    numbers, years = _WEEKS_OF_YEAR[policy, start]
    assert [row[0] for row in rows] == numbers
    assert [row[1] for row in rows] == _ISO_WEEKS  # the ISO functions take no notice
    assert [row[2] for row in rows] == years
    assert [row[3] for row in rows] == _ISO_YEARS
    assert [row[4] for row in rows] == numbers
    assert [row[5] for row in rows] == numbers
    assert [row[6] for row in rows] == years


@pytest.mark.parametrize(
    ("pattern", "parts"),
    [
        ("YYYY-MM-DD", [(temporal.STRFTIME, "%Y-%m-%d")]),
        ("yyyy-mm-dd hh24:mi:ss.ff3", [(temporal.STRFTIME, "%Y-%m-%d %H:%M:%S.%g")]),
        ('DD "of" MMMM, HH12 AM', [(temporal.STRFTIME, "%d of %B, %I %p")]),
        ("FF", [(temporal.STRFTIME, "%f000")]),
        ("SS.FF2", [(temporal.STRFTIME, "%S."), (temporal.FRACTION, "2")]),
        (
            "HH24 TZH:TZM 100%",
            [(temporal.STRFTIME, "%H "), (temporal.ZONE, "TZH:TZM"), (temporal.STRFTIME, " 100%%")],
        ),
    ],
)
def test_format_models_become_strftime_formats(pattern, parts):
    assert temporal.format_model(pattern) == (parts, True)


def test_a_format_without_elements_is_told_apart():
    assert temporal.format_model("999.00") == ([(temporal.STRFTIME, "999.00")], False)
