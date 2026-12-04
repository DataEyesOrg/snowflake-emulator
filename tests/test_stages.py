"""Stages and their files: CREATE STAGE, PUT, GET, LIST, REMOVE."""

from __future__ import annotations

import gzip
import urllib.error
import urllib.request

import pytest
import snowflake.connector
from snowflake.connector import ProgrammingError

from helpers import call, login


@pytest.fixture
def files(tmp_path):
    (tmp_path / "a.csv").write_text("id,name\n1,Ada\n2,Bob\n")
    (tmp_path / "b.csv").write_text("id,name\n3,Cy\n")
    (tmp_path / "out").mkdir()
    return tmp_path


def names(cur) -> list[str]:
    return [row[0] for row in cur.fetchall()]


def test_put_list_get_remove(conn, files):
    cur = conn.cursor()
    cur.execute("create stage st comment = 'landing'")
    assert cur.fetchone() == ("Stage area ST successfully created.",)
    cur.execute(f"put file://{files}/a.csv @st/in")
    source, target, _, _, _, compression, status, _ = cur.fetchone()
    assert (source, target, compression, status) == ("a.csv", "a.csv.gz", "GZIP", "UPLOADED")
    # A wildcard, and the file kept as it is.
    cur.execute(f"put file://{files}/*.csv @st auto_compress=false")
    assert sorted(row[1] for row in cur.fetchall()) == ["a.csv", "b.csv"]

    cur.execute("list @st")
    assert [column.name for column in cur.description] == ["name", "size", "md5", "last_modified"]
    listed = cur.fetchall()
    assert [row[0] for row in listed] == ["st/a.csv", "st/b.csv", "st/in/a.csv.gz"]
    assert listed[0][1] == len("id,name\n1,Ada\n2,Bob\n")
    assert listed[0][3].endswith(" GMT")
    assert names(cur.execute("ls @st/in")) == ["st/in/a.csv.gz"]
    assert names(cur.execute("list @st pattern = '.*b[.]csv'")) == ["st/b.csv"]

    cur.execute(f"get @st/in file://{files}/out")
    assert cur.fetchone()[0] == "a.csv.gz"
    assert gzip.decompress((files / "out" / "a.csv.gz").read_bytes()) == b"id,name\n1,Ada\n2,Bob\n"

    cur.execute("remove @st pattern = '.*b[.]csv'")
    assert cur.fetchall() == [("st/b.csv", "removed")]
    cur.execute("rm @st/in")
    assert cur.fetchall() == [("st/in/a.csv.gz", "removed")]
    assert names(cur.execute("list @st")) == ["st/a.csv"]


def test_a_put_of_the_same_file_again(conn, files):
    cur = conn.cursor()
    cur.execute("create stage st")
    cur.execute(f"put file://{files}/a.csv @st")
    cur.execute(f"put file://{files}/a.csv @st")
    # Drivers that can ask about the file first leave it alone.
    assert cur.fetchone()[6] in ("SKIPPED", "UPLOADED")
    cur.execute(f"put file://{files}/a.csv @st overwrite = true")
    assert cur.fetchone()[6] == "UPLOADED"
    assert names(cur.execute("list @st")) == ["st/a.csv.gz"]


def test_user_and_table_stages(conn, files):
    cur = conn.cursor()
    cur.execute(f"put file://{files}/a.csv @~/staged")
    assert names(cur.execute("list @~")) == ["staged/a.csv.gz"]
    cur.execute("create table t (id int, name varchar)")
    cur.execute(f"put file://{files}/b.csv @%t")
    assert names(cur.execute("list @%t")) == ["b.csv.gz"]
    assert names(cur.execute("list @testdb.public.%t")) == ["b.csv.gz"]
    # The stage of a table follows it through a rename and goes with it.
    cur.execute("alter table t rename to t2")
    assert names(cur.execute("list @%t2")) == ["b.csv.gz"]
    cur.execute("drop table t2")
    cur.execute("create table t2 (id int)")
    assert names(cur.execute("list @%t2")) == []
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("list @%nowhere")
    assert failure.value.errno == 2003


def test_create_show_and_drop_stage(conn):
    cur = conn.cursor()
    cur.execute("create stage st")
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("create stage st")
    assert failure.value.errno == 2002
    cur.execute("create stage if not exists st")
    assert cur.fetchone() == ("ST already exists, statement succeeded.",)
    cur.execute("create or replace temporary stage tmp file_format = (type = json)")
    cur.execute("show stages")
    assert [(row[1], row[2], row[3], row[10]) for row in cur.fetchall()] == [
        ("ST", "TESTDB", "PUBLIC", "INTERNAL"),
        ("TMP", "TESTDB", "PUBLIC", "INTERNAL TEMPORARY"),
    ]
    assert [row[1] for row in cur.execute("show stages like 't%'")] == ["TMP"]
    cur.execute("drop stage st")
    assert cur.fetchone() == ("ST successfully dropped.",)
    with pytest.raises(ProgrammingError) as failure:
        cur.execute("list @st")
    assert failure.value.errno == 2003
    cur.execute("drop stage if exists st")
    with pytest.raises(ProgrammingError):
        cur.execute("drop stage st")


def test_a_temporary_stage_goes_with_its_session(server, conn):
    other = snowflake.connector.connect(
        **server.connection_parameters(database="testdb", schema="public")
    )
    other.cursor().execute("create temporary stage mine")
    assert len(conn.cursor().execute("show stages").fetchall()) == 1
    other.close()
    assert conn.cursor().execute("show stages").fetchall() == []


def test_a_replaced_stage_is_empty(conn, files):
    cur = conn.cursor()
    cur.execute("create stage st")
    cur.execute(f"put file://{files}/a.csv @st")
    cur.execute("create or replace stage st")
    assert names(cur.execute("list @st")) == []


def test_staged_files_need_the_access_token(server, conn, files):
    cur = conn.cursor()
    cur.execute("create stage st")
    cur.execute(f"put file://{files}/a.csv @st auto_compress=false")
    session = login(server)
    put = call(
        server,
        "/queries/v1/query-request",
        {"sqlText": f"put file://{files}/a.csv @testdb.public.st"},
        session["token"],
    )["data"]
    info = put["stageInfo"]
    assert put["command"] == "UPLOAD" and info["locationType"] == "GCS"
    url = f"{info['endPoint']}/{info['location']}a.csv"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with pytest.raises(urllib.error.HTTPError) as refused:
        opener.open(url)
    assert refused.value.code == 401
    request = urllib.request.Request(
        url, headers={"Authorization": f"Bearer {info['creds']['GCS_ACCESS_TOKEN']}"}
    )
    assert opener.open(request).read() == b"id,name\n1,Ada\n2,Bob\n"
