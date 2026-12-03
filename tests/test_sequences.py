"""Sequences, identity columns and EXPLAIN."""

from __future__ import annotations

import json

import pytest
from snowflake.connector import ProgrammingError


def test_every_reference_takes_a_value_of_its_own(conn):
    # The example of the CREATE SEQUENCE page of Snowflake's documentation;
    # how far the second statement jumps is Snowflake's own business.
    cur = conn.cursor()
    cur.execute("create or replace sequence seq_5 start = 1 increment = 5")
    assert cur.fetchone() == ("Sequence SEQ_5 successfully created.",)
    cur.execute("select seq_5.nextval a, seq_5.nextval b, seq_5.nextval c, seq_5.nextval d")
    assert cur.fetchone() == (1, 6, 11, 16)
    cur.execute("select seq_5.nextval, testdb.public.seq_5.nextval")
    assert [column.name for column in cur.description] == ["NEXTVAL", "NEXTVAL"]
    first, second = cur.fetchone()
    assert first > 16 and second > 16 and first != second
    # A subquery hands its value out once, however often it is read.
    cur.execute("select r.a, r.a from (select seq_5.nextval a) r")
    same = cur.fetchone()
    assert same[0] == same[1]


def test_a_sequence_as_a_column_default(conn):
    # The example of "Using Sequences".
    cur = conn.cursor()
    cur.execute("create or replace sequence seq1")
    cur.execute("create or replace table foo (k number default seq1.nextval, v number)")
    cur.execute("insert into foo (v) values (100)")
    cur.execute("insert into foo values (default, 101)")
    cur.execute("insert into foo (v) select v + 2 from foo order by v")
    cur.execute("insert into foo values (1000, 1001)")
    cur.execute("select k, v from foo order by v")
    assert cur.fetchall() == [(1, 100), (2, 101), (3, 102), (4, 103), (1000, 1001)]
    cur.execute("describe table foo")
    assert [row[4] for row in cur.fetchall()] == ["TESTDB.PUBLIC.SEQ1.NEXTVAL", None]


def test_identity_columns(conn):
    cur = conn.cursor()
    cur.execute(
        "create table t (a int autoincrement, b int identity(10, 5), "
        "c int autoincrement start 3 increment -2 order, x varchar)"
    )
    cur.execute("insert into t (x) values ('one'), ('two')")
    cur.execute("insert into t (x) values ('three')")
    cur.execute("select a, b, c, x from t order by a")
    assert cur.fetchall() == [(1, 10, 3, "one"), (2, 15, 1, "two"), (3, 20, -1, "three")]
    cur.execute("describe table t")
    assert [row[4] for row in cur.fetchall()] == [
        "IDENTITY START 1 INCREMENT 1 NOORDER",
        "IDENTITY START 10 INCREMENT 5 NOORDER",
        "IDENTITY START 3 INCREMENT -2 ORDER",
        None,
    ]
    cur.execute("show columns in table t")
    assert [(row[5], row[10]) for row in cur.fetchall()][:1] == [
        ("", "IDENTITY START 1 INCREMENT 1 NOORDER")
    ]
    # No sequence of that kind is listed.
    assert cur.execute("show sequences").fetchall() == []
    # The counter follows the table through a rename; a column added later
    # numbers the rows already there first.
    cur.execute("alter table t rename to t2")
    cur.execute("alter table t2 add column d int identity(100, 100)")
    cur.execute("insert into t2 (x) values ('four')")
    assert cur.execute("select a, b, d from t2 where x = 'four'").fetchone() == (4, 25, 400)


def test_alter_sequence(conn):
    # The example of the ALTER SEQUENCE page: the next value stays, the step changes.
    cur = conn.cursor()
    cur.execute("create sequence s start 1 increment 1 comment = 'first'")
    cur.execute("create table t (i int, j int default s.nextval)")
    cur.execute("insert into t (i) values (1), (2), (3)")
    cur.execute("alter sequence s set increment = -4")
    cur.execute("insert into t (i) values (4), (5)")
    cur.execute("select i, j from t order by i")
    assert cur.fetchall() == [(1, 1), (2, 2), (3, 3), (4, 4), (5, 0)]
    # A renamed sequence is still the one the column reads.
    cur.execute("alter sequence s rename to renamed")
    cur.execute("alter sequence if exists renamed set noorder comment = 'it''s'")
    cur.execute("insert into t (i) values (6)")
    assert cur.execute("select j from t where i = 6").fetchone() == (-4,)
    cur.execute("show sequences")
    names = [column.name for column in cur.description]
    assert names == [
        "created_on", "name", "database_name", "schema_name", "next_value", "interval",
        "owner", "owner_role_type", "comment", "ordered",
    ]  # fmt: skip
    assert [row[1:] for row in cur.fetchall()] == [
        ("RENAMED", "TESTDB", "PUBLIC", -8, -4, "SYSADMIN", "ROLE", "it's", "N")
    ]
    cur.execute("alter sequence renamed unset comment")
    assert cur.execute("show sequences like 'ren%'").fetchone()[8] == ""
    cur.execute("alter sequence if exists nowhere set increment = 2")
    with pytest.raises(ProgrammingError):
        cur.execute("alter sequence nowhere set increment = 2")
    with pytest.raises(ProgrammingError):
        cur.execute("select s.nextval")


def test_create_and_drop_sequence(conn):
    cur = conn.cursor()
    cur.execute("create sequence s")
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("create sequence s")
    assert failure.value.errno == 2002
    cur.execute("create sequence if not exists s")
    assert cur.fetchone() == ("S already exists, statement succeeded.",)
    assert cur.execute("select s.nextval").fetchone() == (1,)
    cur.execute("create or replace sequence s start with 7 increment by 3")
    assert cur.execute("select s.nextval, s.nextval").fetchone() == (7, 10)
    with pytest.raises(ProgrammingError):
        cur.execute("create sequence zero increment = 0")
    cur.execute("drop sequence s")
    assert cur.fetchone() == ("S successfully dropped.",)
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("drop sequence s")
    assert failure.value.errno == 2003
    cur.execute("drop sequence if exists s")
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("select s.nextval")
    assert failure.value.errno == 2003


def test_sequences_go_with_their_schema(conn):
    cur = conn.cursor()
    cur.execute("create schema other")
    cur.execute("create sequence testdb.other.s start = 5")
    assert cur.execute("select s.nextval").fetchone() == (5,)
    assert len(cur.execute("show sequences in schema testdb.other").fetchall()) == 1
    assert len(cur.execute("show sequences in database").fetchall()) == 1
    cur.execute("drop schema other")
    cur.execute("create schema other")
    assert cur.execute("show sequences in account").fetchall() == []


def test_a_column_called_nextval_is_still_a_column(conn):
    cur = conn.cursor()
    assert cur.execute("select t.nextval from (select 7 as nextval) t").fetchone() == (7,)


def test_explain_compiles_and_does_not_run(conn):
    cur = conn.cursor()
    cur.execute("create table t (id int, name varchar)")
    cur.execute("explain select id, upper(name) as shout from t where id > 1")
    names = [column.name for column in cur.description]
    assert names == [
        "step", "id", "parentOperators", "operation", "objects", "alias", "expressions",
        "partitionsTotal", "partitionsAssigned", "bytesAssigned",
    ]  # fmt: skip
    rows = cur.fetchall()
    assert [row[3] for row in rows] == ["GlobalStats", "Result"]
    assert rows[1][6] == "ID, SHOUT"
    cur.execute("explain insert into t values (1, 'a')")
    assert cur.execute("select count(*) from t").fetchone() == (0,)
    plan = json.loads(cur.execute("explain using json select 1 as one").fetchone()[0])
    assert plan["Operations"][0][0]["expressions"] == ["ONE"]
    assert "Result" in cur.execute("explain using text select 1").fetchone()[0]
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("explain select * from nowhere")
    assert failure.value.errno == 2003
