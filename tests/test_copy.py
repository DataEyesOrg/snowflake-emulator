"""File formats, COPY INTO a table and queries over staged files."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from snowflake.connector import ProgrammingError
from snowflake.connector.pandas_tools import write_pandas

PEOPLE = 'id,name,born,score\n1,Ada,1815-12-10,9.5\n2,"Bob, Jr.",17-DEC-1980,\n3,\\N,,7\n'
QUOTED = "file_format = (type = csv skip_header = 1 field_optionally_enclosed_by = '\"')"


@pytest.fixture
def stage(conn, tmp_path):
    """Put files into a fresh stage: stage(name, content, folder) -> None."""
    cur = conn.cursor()
    cur.execute("create stage st")

    def put(name: str, content: str | bytes, folder: str = "") -> None:
        path = tmp_path / name
        if isinstance(content, str):
            path.write_text(content)
        else:
            path.write_bytes(content)
        cur.execute(f"put file://{path} @st/{folder} auto_compress=false")

    return put


def test_copy_csv_into_a_table(conn, stage):
    cur = conn.cursor()
    stage("people.csv", PEOPLE)
    cur.execute("create table people (id int, name varchar, born date, score number(4, 1))")
    cur.execute(f"copy into people from @st {QUOTED}")
    assert [column.name for column in cur.description] == [
        "file", "status", "rows_parsed", "rows_loaded", "error_limit", "errors_seen",
        "first_error", "first_error_line", "first_error_character", "first_error_column_name",
    ]  # fmt: skip
    assert cur.fetchall() == [("st/people.csv", "LOADED", 3, 3, 1, 0, None, None, None, None)]
    cur.execute("select * from people order by id")
    assert cur.fetchall() == [
        (1, "Ada", dt.date(1815, 12, 10), Decimal("9.5")),
        (2, "Bob, Jr.", dt.date(1980, 12, 17), None),
        (3, None, None, Decimal("7.0")),
    ]


def test_a_file_is_loaded_once_unless_forced(conn, stage):
    cur = conn.cursor()
    stage("a.csv", "1\n2\n")
    cur.execute("create table t (id int)")
    assert cur.execute("copy into t from @st").fetchone()[1] == "LOADED"
    assert cur.execute("copy into t from @st").fetchall() == [
        ("Copy executed with 0 files processed.",)
    ]
    # Another file is loaded; the one already loaded is still left alone.
    stage("b.csv", "3\n")
    assert [row[0] for row in cur.execute("copy into t from @st")] == ["st/b.csv"]
    assert cur.execute("copy into t from @st force = true").fetchall()[0][3] == 2
    assert cur.execute("select count(*) from t").fetchone() == (6,)
    # Another table has a history of its own.
    cur.execute("create table u (id int)")
    assert len(cur.execute("copy into u from @st").fetchall()) == 2


def test_files_pattern_and_purge(conn, stage):
    cur = conn.cursor()
    for name in ("a.csv", "b.csv", "c.txt"):
        stage(name, f"{name}\n", "in")
    cur.execute("create table t (name varchar)")
    cur.execute("copy into t from @st/in files = ('b.csv')")
    assert [row[0] for row in cur.fetchall()] == ["st/in/b.csv"]
    cur.execute("copy into t from @st pattern = '.*[.]txt' purge = true")
    assert [row[0] for row in cur.fetchall()] == ["st/in/c.txt"]
    assert [row[0] for row in cur.execute("list @st")] == ["st/in/a.csv", "st/in/b.csv"]
    assert cur.execute("select name from t order by 1").fetchall() == [("b.csv",), ("c.txt",)]
    with pytest.raises(ProgrammingError):
        cur.execute("copy into t from @st/in files = ('nowhere.csv')")


def test_on_error(conn, stage):
    cur = conn.cursor()
    stage("good.csv", "1,a\n2,b\n")
    stage("bad.csv", "10,x\n11,y,extra\nword,z\n12,w\n")
    cur.execute("create table t (id int, name varchar)")
    # The default: nothing is loaded, not even from the good file.
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("copy into t from @st")
    assert failure.value.errno == 100080
    assert "Number of columns in file (3) does not match" in str(failure.value)
    assert "line 2" in str(failure.value)
    assert cur.execute("select count(*) from t").fetchone() == (0,)

    cur.execute("copy into t from @st on_error = skip_file")
    rows = {row[0]: row for row in cur.fetchall()}
    assert rows["st/good.csv"][1:4] == ("LOADED", 2, 2)
    assert rows["st/bad.csv"][1:4] == ("LOAD_FAILED", 4, 0)
    assert rows["st/bad.csv"][7] == 2

    # A file that failed is tried again; row by row this time.
    cur.execute("copy into t from @st on_error = continue")
    assert cur.fetchall()[0][:6] == ("st/bad.csv", "PARTIALLY_LOADED", 4, 2, 4, 2)
    assert cur.execute("select id from t order by 1").fetchall() == [(1,), (2,), (10,), (12,)]


def test_a_value_that_does_not_convert(conn, stage):
    cur = conn.cursor()
    stage("a.csv", "1,2024-01-01\n2,not a date\n")
    cur.execute("create table t (id int, day date)")
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("copy into t from @st")
    assert "st/a.csv" in str(failure.value)
    cur.execute("copy into t from @st on_error = continue")
    assert cur.fetchone()[1:8:1][:5] == ("PARTIALLY_LOADED", 2, 1, 2, 1)
    assert cur.execute("select * from t").fetchall() == [(1, dt.date(2024, 1, 1))]


def test_csv_format_options(conn, stage):
    cur = conn.cursor()
    stage("a.txt", "id|name|note\r\n 1 | Ada |NULL\r\n\r\n2|'O''Neil|x'|\r\n")
    cur.execute("create table t (id int, name varchar, note varchar)")
    cur.execute(
        "create or replace file format piped type = csv field_delimiter = '|' skip_header = 1 "
        "trim_space = true null_if = ('NULL') field_optionally_enclosed_by = '\\'' "
        "skip_blank_lines = true empty_field_as_null = false"
    )
    assert cur.fetchone() == ("File format PIPED successfully created.",)
    cur.execute("copy into t from @st file_format = (format_name = 'piped')")
    assert cur.execute("select * from t order by id").fetchall() == [
        (1, "Ada", None),
        (2, "O'Neil|x", ""),
    ]
    cur.execute("show file formats")
    shown = cur.fetchone()
    assert shown[1:5] == ("PIPED", "TESTDB", "PUBLIC", "CSV")
    assert json.loads(shown[7])["FIELD_DELIMITER"] == "|"
    cur.execute("drop file format piped")
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("copy into t from @st file_format = (format_name = 'piped') force = true")
    assert failure.value.errno == 2003
    with pytest.raises(ProgrammingError):
        cur.execute("create file format wrong type = csv no_such_option = 1")


def test_column_count_and_named_columns(conn, stage):
    cur = conn.cursor()
    stage("a.csv", "1,a,extra\n2\n")
    cur.execute("create table t (id int, name varchar default 'none', seen int)")
    cur.execute(
        "copy into t (id, name) from @st "
        "file_format = (type = csv error_on_column_count_mismatch = false)"
    )
    assert cur.execute("select * from t order by id").fetchall() == [
        (1, "a", None),
        (2, None, None),
    ]


def test_formats_of_dates_and_a_tab_delimiter(conn, stage):
    cur = conn.cursor()
    stage("a.tsv", "31/12/2024\t2024-12-31T23:59\tCAFE\n")
    cur.execute("create table t (d date, ts timestamp_ntz, b binary)")
    cur.execute(
        "copy into t from @st file_format = (type = csv field_delimiter = '\\t' "
        "date_format = 'DD/MM/YYYY' timestamp_format = 'YYYY-MM-DD\"T\"HH24:MI')"
    )
    assert cur.execute("select d, ts, hex_encode(b) from t").fetchone() == (
        dt.date(2024, 12, 31),
        dt.datetime(2024, 12, 31, 23, 59),
        "CAFE",
    )


def test_compressed_files_are_read_by_their_extension(conn, stage):
    cur = conn.cursor()
    stage("a.csv.gz", gzip.compress(b"1\n2\n"))
    cur.execute("create table t (id int)")
    assert cur.execute("copy into t from @st").fetchone()[3] == 2


def test_copy_json(conn, stage):
    cur = conn.cursor()
    stage("docs.json", '{"id": 1, "tags": ["a"], "who": {"name": "Ada"}}\n{"id": 2, "Tags": []}\n')
    stage("array.json", '[{"id": 7, "x": null}, {"id": 8}]', "arr")
    cur.execute("create table docs (v variant)")
    cur.execute("copy into docs from @st/docs.json file_format = (type = json)")
    assert cur.fetchone()[1:4] == ("LOADED", 2, 2)
    cur.execute("select v:id::int, v:who.name::varchar from docs order by 1")
    assert cur.fetchall() == [(1, "Ada"), (2, None)]

    # By the names of the columns; a key of another case counts when asked to.
    cur.execute("create table typed (id int, tags array)")
    cur.execute(
        "copy into typed from @st/docs.json file_format = (type = json) "
        "match_by_column_name = case_insensitive"
    )
    cur.execute("select id, array_size(tags) from typed order by id")
    assert cur.fetchall() == [(1, 1), (2, 0)]

    # One row per element of an outer array, and a transformation.
    cur.execute("create table ids (id int, twice int)")
    cur.execute(
        "copy into ids from (select $1:id, $1:id * 2 from @st/arr) "
        "file_format = (type = json strip_outer_array = true)"
    )
    assert cur.execute("select * from ids order by 1").fetchall() == [(7, 14), (8, 16)]

    cur.execute("create table two (a variant, b variant)")
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("copy into two from @st/docs.json file_format = (type = json)")
    assert "one and only one column" in str(failure.value)


def test_copy_parquet(conn, stage, tmp_path):
    cur = conn.cursor()
    table = pa.table(
        {
            "ID": [1, 2],
            "name": ["a", None],
            "at": [dt.datetime(2024, 1, 2, 3, 4, 5), None],
            "amount": [Decimal("1.50"), Decimal("2.25")],
            "tags": [["x", "y"], []],
        }
    )
    pq.write_table(table, tmp_path / "data.parquet")
    cur.execute(f"put file://{tmp_path}/data.parquet @st")
    cur.execute("create table t (id int, name varchar, at timestamp_ntz, amount number(10, 2))")
    cur.execute(
        "copy into t from @st file_format = (type = parquet) "
        "match_by_column_name = case_insensitive"
    )
    assert cur.fetchone()[1:4] == ("LOADED", 2, 2)
    assert cur.execute("select * from t order by id").fetchall() == [
        (1, "a", dt.datetime(2024, 1, 2, 3, 4, 5), Decimal("1.50")),
        (2, None, None, Decimal("2.25")),
    ]
    # With the case kept only ID is a column of the table.
    cur.execute("truncate table t")
    cur.execute(
        "copy into t from @st file_format = (type = parquet) "
        "match_by_column_name = case_sensitive force = true"
    )
    assert cur.execute("select id, name from t order by id").fetchall() == [(1, None), (2, None)]
    cur.execute("create or replace file format pq type = parquet")
    cur.execute("select $1:tags[1]::varchar, $1:ID::int from @st (file_format => 'pq') order by 2")
    assert cur.fetchall() == [("y", 1), (None, 2)]
    cur.execute("select column_name, type from table(infer_schema(location => '@st', "
                "file_format => 'pq')) order by order_id")  # fmt: skip
    assert cur.fetchall() == [
        ("ID", "NUMBER(38, 0)"),
        ("name", "TEXT"),
        ("at", "TIMESTAMP_NTZ"),
        ("amount", "NUMBER(3, 2)"),
        ("tags", "ARRAY"),
    ]


def test_select_from_a_stage(conn, stage):
    cur = conn.cursor()
    stage("a.csv", "id|name\n1|Ada\n", "in")
    stage("b.csv", "id|name\n2|Bob\n3|Cy\n", "in")
    cur.execute("create file format piped type = csv field_delimiter = '|' skip_header = 1")
    cur.execute(
        "select t.$1::int, $2, metadata$filename, metadata$file_row_number "
        "from @st/in (file_format => 'piped') t order by 1"
    )
    assert cur.fetchall() == [
        (1, "Ada", "in/a.csv", 1),
        (2, "Bob", "in/b.csv", 1),
        (3, "Cy", "in/b.csv", 2),
    ]
    cur.execute("select count(*) from @st (file_format => 'piped', pattern => '.*b[.]csv')")
    assert cur.fetchone() == (2,)
    # Without a format a file is CSV, each line a record.
    assert cur.execute("select $1 from @st/in/a.csv order by 1").fetchall() == [
        ("1|Ada",),
        ("id|name",),
    ]
    # A column past the last field is NULL, as in Snowflake.
    assert cur.execute("select $3 from @st/in/a.csv").fetchall() == [(None,), (None,)]
    with pytest.raises(ProgrammingError):
        cur.execute("create view v as select $1 from @st")


def test_the_format_of_the_stage_and_of_a_table_stage(conn, tmp_path):
    cur = conn.cursor()
    (tmp_path / "a.json").write_text('{"id": 1}\n')
    cur.execute("create stage docs file_format = (type = json)")
    cur.execute("create table t (v variant)")
    cur.execute(f"put file://{tmp_path}/a.json @docs")
    cur.execute(f"put file://{tmp_path}/a.json @%t")
    assert cur.execute("select $1:id::int from @docs").fetchone() == (1,)
    cur.execute("copy into t from @docs")
    cur.execute("copy into t from @%t file_format = (type = json)")
    assert cur.fetchone()[0] == "a.json.gz"
    assert cur.execute("select count(*) from t").fetchone() == (2,)


def test_write_pandas(conn):
    cur = conn.cursor()
    frame = pd.DataFrame(
        {
            "ID": [1, 2],
            "NAME": ["a", None],
            "AT": [dt.datetime(2024, 1, 2, 3, 4, 5), dt.datetime(2025, 1, 1)],
            "AMOUNT": [1.5, 2.25],
        }
    )
    expected = [
        (1, "a", dt.datetime(2024, 1, 2, 3, 4, 5), 1.5),
        (2, None, dt.datetime(2025, 1, 1), 2.25),
    ]
    cur.execute("create table existing (id int, name varchar, at timestamp_ntz, amount float)")
    success, _, rows, _ = write_pandas(conn, frame, "EXISTING")
    assert (success, rows) == (True, 2)
    assert cur.execute("select * from existing order by id").fetchall() == expected
    success, _, rows, _ = write_pandas(conn, frame, "CREATED", auto_create_table=True)
    assert (success, rows) == (True, 2)
    assert cur.execute("select * from created order by 1").fetchall() == expected
    # The stages it made are temporary: they go with the session.
    assert {row[10] for row in cur.execute("show stages")} <= {"INTERNAL TEMPORARY"}
