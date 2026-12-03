"""Session variables: SET, UNSET, $name, IDENTIFIER and SHOW VARIABLES."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
import snowflake.connector
from snowflake.connector import ProgrammingError


def test_a_variable_stands_where_a_literal_does(conn):
    cur = conn.cursor()
    cur.execute("set (n, name, rate, on_date) = (40, 'Ada', 2.5, '2024-03-01'::date)")
    assert cur.fetchone() == ("Statement executed successfully.",)
    cur.execute("select $n, $name, $rate, $n + 1 as next, dateadd(day, 1, $on_date)")
    assert cur.fetchone() == (40, "Ada", Decimal("2.5"), 41, dt.date(2024, 3, 2))
    # An unaliased variable is a column named after it.
    assert [column.name for column in cur.description][:2] == ["$N", "$NAME"]
    cur.execute("create table t (id int, who varchar)")
    cur.execute("insert into t values ($n, $name), ($n + 1, 'Bob')")
    assert cur.execute("select who from t where id = $n").fetchall() == [("Ada",)]


def test_every_value_is_worked_out_before_any_is_assigned(conn):
    # The example of the SET page of Snowflake's documentation.
    cur = conn.cursor()
    cur.execute("set (min, max) = (40, 70)")
    cur.execute("set (min, max) = (50, 2 * $min)")
    assert cur.execute("select $min, $max").fetchone() == (50, 80)


def test_a_variable_from_a_query(conn):
    cur = conn.cursor()
    cur.execute("create table t (id int)")
    cur.execute("insert into t values (1), (2), (5)")
    cur.execute("set top = (select max(id) from t)")
    assert cur.execute("select $top").fetchone() == (5,)


def test_a_variable_from_a_bind(server):
    snowflake.connector.paramstyle = "qmark"
    try:
        with snowflake.connector.connect(**server.connection_parameters()) as bound:
            cur = bound.cursor()
            cur.execute("set (label, size) = (?, ?)", ("bound", 3))
            assert cur.execute("select $label, $size + ?", (1,)).fetchone() == ("bound", 4)
    finally:
        snowflake.connector.paramstyle = "pyformat"


def test_names_are_case_insensitive_and_unset_forgets(conn):
    cur = conn.cursor()
    cur.execute("set (A, b, c) = (1, 2, 3)")
    assert cur.execute("select $a, $B").fetchone() == (1, 2)
    cur.execute("unset a")
    cur.execute("UNSET (b, c)")
    cur.execute("unset never_set")  # nothing to forget, and no error
    assert cur.execute("show variables").fetchall() == []
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("select $a")
    assert failure.value.errno == 2211
    assert "Session variable '$A' does not exist" in str(failure.value)


def test_show_variables(conn):
    # The example of the SHOW VARIABLES page, with a text and a date added.
    cur = conn.cursor()
    cur.execute("set (min, max, who, day) = (40, 70, 'Ada', '2024-03-01'::date)")
    cur.execute("show variables")
    names = [column.name for column in cur.description]
    assert names == ["session_id", "created_on", "updated_on", "name", "value", "type", "comment"]
    assert [row[3:] for row in cur.fetchall()] == [
        ("DAY", "2024-03-01", "date", ""),
        ("MAX", "70", "fixed", ""),
        ("MIN", "40", "fixed", ""),
        ("WHO", "Ada", "text", ""),
    ]
    assert [row[3] for row in cur.execute("show variables like 'm%'")] == ["MAX", "MIN"]


def test_getvariable_knows_names_in_upper_case_only(conn):
    cur = conn.cursor()
    cur.execute("set var_artist_name = 'Jackson Browne'")
    cur.execute("select getvariable('var_artist_name'), getvariable('VAR_ARTIST_NAME')")
    assert cur.fetchone() == (None, "Jackson Browne")


def test_identifier_names_a_table_or_a_column_by_text(conn):
    cur = conn.cursor()
    cur.execute("set (my_table, my_column) = ('testdb.public.things', 'id')")
    cur.execute("create table identifier($my_table) (id int)")
    cur.execute("insert into identifier($my_table) values (1), (2)")
    assert cur.execute("select count(*) from things").fetchone() == (2,)
    cur.execute("select identifier($my_column) from table($my_table) order by 1")
    assert cur.fetchall() == [(1,), (2,)]
    assert cur.execute("select max(identifier('ID')) from identifier('things')").fetchone() == (2,)
    cur.execute("drop table identifier($my_table)")
    with pytest.raises(ProgrammingError):
        cur.execute("select * from things")


def test_variables_belong_to_their_session(server, conn):
    conn.cursor().execute("set mine = 1")
    other = snowflake.connector.connect(**server.connection_parameters())
    try:
        with pytest.raises(ProgrammingError):
            other.cursor().execute("select $mine")
    finally:
        other.close()


def test_a_script_sets_and_reads_a_variable(conn):
    cur = conn.cursor()
    cur.execute("set step = 2; set step = $step * 3; select $step", num_statements=3)
    cur.nextset()
    cur.nextset()
    assert cur.fetchall() == [(6,)]
