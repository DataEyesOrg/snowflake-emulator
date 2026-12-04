# snowflake-emulator

A local Snowflake emulator. It speaks the protocol Snowflake drivers use, so
existing code connects to it unchanged, and runs the SQL on DuckDB.

The goal is to develop and test Snowflake pipelines on a laptop or in CI
without an account and without spending credits.

**Status: early.** The Python connector, Snowflake CLI and dbt work against
it; see [what works](#what-works) and the [implementation plan](docs/PLAN.md).

## Quick start

Requires [uv](https://docs.astral.sh/uv/) and Python 3.11+.

```sh
uv sync
uv run sfemu serve            # listens on 127.0.0.1:8085
```

Point the Snowflake connector at it by adding `host`, `port` and `protocol`:

```python
import snowflake.connector

conn = snowflake.connector.connect(
    user="anyone",
    password="anything",
    account="local",
    host="127.0.0.1",
    port=8085,
    protocol="http",
    database="demo",
)
cur = conn.cursor()
cur.execute("create table orders as select 1 id, 9.99::number(10, 2) amount")
print(cur.execute("select * from orders").fetchall())
```

Credentials are not checked. The database and schema named at login are
created if they are missing; pass `--no-auto-create` to get Snowflake's
behaviour instead (the login succeeds with no current database).

State lives in memory and is gone when the server stops.

### In tests

```python
from sfemu.testing import running_server

with running_server() as server:
    conn = snowflake.connector.connect(**server.connection_parameters(database="demo"))
```

Each `running_server()` is a fresh, empty emulator on a free port.

### In Docker

```sh
docker compose up        # or: docker build -t sfemu . && docker run -p 8085:8085 sfemu
```

Point drivers at `host: 127.0.0.1`, `port: 8085`, `protocol: http`. State is
in memory; restarting the container resets the emulator.

## What works

Verified by the test suite with `snowflake-connector-python` 5.2, 3.15 and 4.8,
Snowflake CLI 3.34 and dbt (dbt Core 1.11 with dbt-snowflake, and the dbt
Fusion engine 2.0): `dbt seed`, `run`, `test`, `snapshot`, `build` and
`docs generate`, with table, view and incremental (merge, delete+insert,
append) models.

| Area | Supported |
|---|---|
| Protocol | login, query, logout; JSON and Arrow result formats; multi-statement requests (`num_statements`, `MULTI_STATEMENT_COUNT`); results and status of a recent query by its id |
| Queries | `SELECT` and set operations, translated by sqlglot; columns by position (`$1`, `t.$2`) and `COLUMN1` ... of a `VALUES` clause; `RESULT_SCAN` and `LAST_QUERY_ID` over the results of recent statements |
| Semi-structured | `VARIANT`, `OBJECT` and `ARRAY` columns and values; paths (`v:a.b[0]`, `v['a']`, `GET`, `GET_PATH`); `PARSE_JSON`, `TRY_PARSE_JSON`, `CHECK_JSON`, `TO_VARIANT`, `TO_JSON`, `TO_ARRAY`; `OBJECT_CONSTRUCT` (also `_KEEP_NULL` and `OBJECT_CONSTRUCT(*)`), `OBJECT_INSERT` / `DELETE` / `PICK` / `KEYS`, `OBJECT_AGG`; `ARRAY_CONSTRUCT`, `ARRAY_AGG` and the `ARRAY_*` functions; `FLATTEN` with `PATH`, `OUTER`, `RECURSIVE` and `MODE`; `TYPEOF`, `IS_*`, `AS_*`; the implicit conversion of a `VARIANT` compared with or used as a typed value |
| Conversion | `TRY_CAST`, `TRY_TO_NUMBER` / `DECIMAL` / `DOUBLE` / `BOOLEAN` / `DATE` / `TIME` / `TIMESTAMP*` and their `TO_*` forms; numeric format models in `TO_CHAR` and `TO_NUMBER` (`'999,990.00'`, `'$99.0'`, `'TM9'`); `TO_TIMESTAMP` of text, of an epoch number and of a string of digits |
| Dates and times | `DATEADD`, `DATEDIFF`, `DATE_TRUNC`, `LAST_DAY`, `ADD_MONTHS`, `MONTHS_BETWEEN`, `NEXT_DAY`, `*_FROM_PARTS`, `EXTRACT` and the `YEAR` ... `DAYOFWEEKISO` family, `INTERVAL` arithmetic, with a `DATE` staying a `DATE`; `TO_CHAR` and `TO_DATE` / `TO_TIME` / `TO_TIMESTAMP` with format models; `CONVERT_TIMEZONE`; dates and timestamps as text in the session's `*_OUTPUT_FORMAT`, read by its `*_INPUT_FORMAT`; `WEEK_START` and `WEEK_OF_YEAR_POLICY`; `TIMESTAMP_TZ` columns |
| Functions | the conditional, numeric, bitwise, string, regular-expression, hashing, aggregate and window functions sqlglot translates, checked by `tests/conformance/functions.sql`; on top of them `BOOLAND` / `BOOLOR` / `BOOLXOR` / `BOOLNOT`, `HASH`, `GETBIT`, `WIDTH_BUCKET`, `HAVERSINE`, `HLL`, `RATIO_TO_REPORT`, `CONDITIONAL_TRUE_EVENT`, `SPLIT_TO_TABLE`, `STRTOK_SPLIT_TO_TABLE`, the `MAP_*` functions, `FROM DUAL` and the `CURRENT_*` context functions |
| DML | `INSERT`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE`, with Snowflake's row-count result sets |
| DDL | `CREATE` / `DROP` for databases, schemas, tables (also transient and temporary, `LIKE` and `CLONE`), views; `TRUNCATE`; `ALTER TABLE` / `VIEW` (rename, also into another schema; `SWAP WITH`; add / drop / rename / retype column; primary keys; comments); `COMMENT ON`; sequences (`CREATE` / `ALTER` / `DROP SEQUENCE`, `seq.NEXTVAL`, also as a column default) and `AUTOINCREMENT` / `IDENTITY` columns |
| Loading | internal stages: named (`CREATE` / `DROP` / `SHOW STAGES`, also temporary), user (`@~`) and table (`@%t`) stages; `PUT`, `GET`, `LIST`, `REMOVE`; file formats (`CREATE` / `DROP` / `SHOW FILE FORMATS`, or inline) for CSV, JSON and Parquet; `COPY INTO <table>` with `FILES`, `PATTERN`, `ON_ERROR`, `FORCE`, `PURGE`, `MATCH_BY_COLUMN_NAME` and transformations (`FROM (SELECT $1, ... FROM @stage)`); `SELECT ... FROM @stage` with `METADATA$FILENAME` and `METADATA$FILE_ROW_NUMBER`; `INFER_SCHEMA`; `write_pandas` |
| Catalog | `SHOW` databases, schemas, objects, tables, views (with `TERSE`, `LIKE`, `STARTS WITH`, `LIMIT ... FROM`), columns, primary, unique and imported keys, sequences, session parameters and variables; `DESCRIBE TABLE` / `VIEW`; `INFORMATION_SCHEMA` views `SCHEMATA`, `TABLES`, `VIEWS`, `COLUMNS` |
| Access control | none: `GRANT` and `REVOKE` are accepted and ignored, `SHOW GRANTS` is empty |
| Session | `USE`, `ALTER SESSION`, login session parameters, `BEGIN` / `COMMIT` / `ROLLBACK`, `CURRENT_*()`; session variables: `SET`, `UNSET`, `$name`, `GETVARIABLE`, `IDENTIFIER(...)` and `TABLE($name)` |
| Binding | client-side (pyformat) and positional `?` for numbers, text, booleans, dates, times, timestamps and binary; `executemany` as an array bind |
| Results | Arrow for `fetch_pandas_all` / `get_result_batches`; large results in downloadable chunks |
| Errors | Snowflake error codes and SQLSTATEs for the common failures |

Token renewal and heartbeat are implemented and tested over plain HTTP, but
no driver has exercised them yet.

Statements outside this list are rejected with Snowflake's
`000002 (0A000): Unsupported feature` instead of being passed to DuckDB. A
statement that passes here by accident and fails on Snowflake is worse than
one that fails here honestly. The same goes for what hides inside an accepted
statement: functions the emulator has no Snowflake model for and DuckDB's
table functions (`read_csv`, `range`, `unnest`, ...). Table and view names are
case-sensitive, as on Snowflake.

SQL has no access to the server's files or network: DuckDB runs with external
access switched off.

Results follow the format the driver negotiated at login: a driver asking for
Arrow (`PYTHON_CONNECTOR_QUERY_RESULT_FORMAT=arrow`, the Python connector's
default when pyarrow is installed) gets Arrow for `SELECT`s, including large
results split into downloadable chunks; other statements answer in JSON, as
they do on Snowflake.

## Known differences from Snowflake

- The session time zone defaults to `UTC`, not `America/Los_Angeles`.
- A `TIMESTAMP_TZ` keeps its instant but not the offset it was written
  with: it is typed `TIMESTAMP_TZ` in the catalog and in results, and reads
  with the offset of the session's time zone. `'12:00 +02:00'` put into one
  comes back as `10:00 +00:00` in a UTC session. For the same reason
  `CONVERT_TIMEZONE` with two arguments returns the target zone's wall clock
  as a `TIMESTAMP_NTZ`.
- Integer types are `NUMBER(38, 0)`. Arithmetic of whole numbers written
  out is done before DuckDB sees it, so `2147483647 + 1` does not overflow;
  an integer DuckDB computes itself (`COUNT(*)`, `SEQ4()`) is still 64-bit.
- Division and `AVG` give a `FLOAT` where Snowflake gives a `NUMBER` with
  six more decimals: `1 / 3` is `0.3333333333333333`, not `0.333333`. A
  `FLOAT` as text keeps DuckDB's form (`1.0`, not `1`).
- `HASH` is stable and tells values apart, but its values are not
  Snowflake's. `ROUND` and `TRUNC` take a scale that is a constant.
- Not there: `CONNECT BY`, `MATCH_RECOGNIZE`, collations, `SOUNDEX`,
  `PARSE_URL`, `PARSE_IP`, `SYSTEM$TYPEOF`, `CONDITIONAL_CHANGE_EVENT`,
  bitmap functions, UDFs, procedures.
  Each is refused with an error instead of running differently.
- A sequence hands out `start`, `start + step`, ... with no gaps of its
  own; Snowflake's may skip ahead between statements. A clone of a table
  with an identity column shares the counter with the original instead of
  getting its own. `TABLE(GETNEXTVAL(seq))` and `DESCRIBE SEQUENCE` are not
  there, and a view that reads a sequence shows the emulator's own function
  in its definition.
- A session variable is written into the statement as a literal, so a view
  created with `$name` in it keeps the value of that moment. The 16 KB limit
  on a text variable is not enforced.
- `EXPLAIN` compiles the statement and fails where Snowflake's would, but
  the plan it returns is a stub of two rows (`GlobalStats`, `Result`):
  Snowflake's plan describes an engine that is not here.
- Stages: a driver is told the stage is a Google Cloud Storage bucket at
  the emulator's own address, and sends its files there over plain HTTP,
  unencrypted. The files live in a temporary directory that goes with the
  emulator (`sfemu serve --stage-dir` keeps them elsewhere; what is known
  about them is still lost on a restart). External stages (`URL = 's3://...'`)
  can be created but not read.
- `COPY INTO`: no unloading (`COPY INTO @stage`), no `VALIDATION_MODE`, no
  Avro, ORC or XML. With `ON_ERROR = SKIP_FILE` or `CONTINUE` inside an open
  transaction the first bad row fails the statement, as DuckDB aborts the
  transaction. `first_error_character` and `first_error_column_name` are
  always empty, and the error texts are DuckDB's where Snowflake has its own.
  `INFER_SCHEMA` reads Parquet files and CSV files with `PARSE_HEADER`.
- Column names are matched case-insensitively (`"id"` finds `ID`); table and
  view names are not.
- A function that sqlglot models but Snowflake does not have (a handful of
  DuckDB and other dialects' functions) is not rejected.
- An unaliased expression is named after sqlglot's rendering of it
  (`1 + 1`), which can differ in spacing from the text as typed (`1+1`).
- Error messages for cases not yet mapped carry DuckDB's wording.
- `AUTOCOMMIT = FALSE` is accepted but not applied.
- A statement that fails inside an explicit transaction aborts it: everything
  until `ROLLBACK` fails too. Snowflake would carry on with the transaction.
- Primary, unique and foreign keys are recorded and, as on Snowflake, not
  enforced. A foreign key may name a table that does not exist; it is then
  left out of `SHOW IMPORTED KEYS`. A key is dropped by constraint name or
  with `DROP PRIMARY KEY`; `DROP UNIQUE (...)`, `DROP FOREIGN KEY (...)` and
  `SHOW EXPORTED KEYS` are not supported.
- A table or view can be renamed into another schema but not into another
  database. Moving it recreates it, so views that select from it must be
  recreated, as on Snowflake.
- `RESULT_SCAN` reads the results of the last 256 statements, from any
  session; Snowflake keeps results for 24 hours and only shows them to the
  user who ran the query. `LAST_QUERY_ID` does not count failed statements.
- Temporary tables are dropped when their session ends, but until then other
  sessions can see them.
- The catalog has no history: every object reports the emulator's start time
  as its creation time, `SYSADMIN` as its owner, and transient tables are
  listed as ordinary ones. View definitions are shown as DuckDB rewrote them.
- `/` on integers gives a `FLOAT`, where Snowflake gives a `NUMBER` with six
  decimal places.

Dates and conversions:

- Timestamps and times keep microseconds, not nanoseconds.
- `DATEADD`, `DATE_TRUNC` and `+ INTERVAL` return a `DATE` for a `DATE` when
  the argument is known to be one, which is followed the same way as for
  `VARIANT` (see below). Where it is not known the result is a
  `TIMESTAMP_NTZ` with the same value.
- A date or timestamp becomes text in the session's `*_OUTPUT_FORMAT`,
  Snowflake's defaults unless set. A view keeps the format of the session
  that created it, and so it does the input formats and the week settings
  below.
- Text is read as a date the way Snowflake's `AUTO` detection reads it: ISO
  dates and timestamps, the other layouts its documentation lists
  (`17-DEC-1980`, `12/17/1980`, `Thu, 21 Dec 2000 16:01:07 +0200`,
  `04:01 PM`), and a string of digits as an epoch. `DATE_INPUT_FORMAT`,
  `TIME_INPUT_FORMAT` and `TIMESTAMP_INPUT_FORMAT` replace the detection
  with one format. This holds for `TO_DATE` and its kin, casts, and text
  inserted into or compared with a column of dates; text that reaches a
  date column some other way (a bind, a column whose type is not known) is
  read by DuckDB's rules, which are ISO only.
- `WEEK_START` and `WEEK_OF_YEAR_POLICY` are applied to `DAYOFWEEK`, `WEEK`,
  `YEAROFWEEK`, `DATE_TRUNC`, `LAST_DAY` and `DATEDIFF` by weeks, and to the
  same date parts in `EXTRACT` / `DATE_PART`; the results match the examples
  of Snowflake's documentation.
- Format models know `YYYY`, `YY`, `MM`, `MON`, `MMMM`, `DD`, `DY`, `HH24`,
  `HH12`, `AM` / `PM`, `MI`, `SS`, `FF0`-`FF9`, `TZH` and `TZM`; anything else
  in a format stands for itself. A format must be a literal.
- Numeric formats in `TO_CHAR` and `TO_NUMBER` know `9`, `0`, `.` / `D`,
  `,` / `G`, `$`, `S`, `MI`, `B`, `X`, `FM`, literals around the number,
  `TM` / `TM9` / `TME`, the exponents `EE` ... `EEEEEEE`, `%` and `|`
  between alternatives. `FX` and `TM9(...)` with parameters are refused. A
  fraction is rounded half up. The blanks an exponent format pads with are
  this emulator's reading of the rules, not checked against Snowflake.
  Formats run row by row in Python.
- Not supported: `TRY_TO_BINARY`.

Semi-structured data:

- `VARIANT`, `OBJECT` and `ARRAY` are stored alike. Which of them a column
  is is recorded when it is declared and followed into `CREATE TABLE AS`,
  views, `LIKE` and `CLONE`, so `DESCRIBE`, `SHOW COLUMNS`,
  `INFORMATION_SCHEMA` and the types of a result tell them apart. Where it
  cannot be followed (a view with a column list over `SELECT *`) the column
  is reported as `VARIANT`. Nothing checks the values: an `OBJECT` can be
  inserted into an `ARRAY` column.
- Structured types (`ARRAY(NUMBER)`, `OBJECT(a INT)`, `MAP(...)`) are
  accepted and kept as a plain `ARRAY` or `OBJECT`, a `MAP` as an `OBJECT`:
  the catalog shows them so, and the types of the elements are not
  enforced. The `MAP_*` functions work on them. `NOT NULL` inside such a
  type is a syntax error.
- Arithmetic, `SUM` and `AVG` on a `VARIANT` give a `FLOAT`. `MIN` and `MAX`
  of a `VARIANT` compare the values as text.
- A value put into a `VARIANT` keeps no type of its own beyond JSON's: a date
  or timestamp becomes a string, and `TYPEOF` reports a `FLOAT` as `DECIMAL`.
  A number taken out of a document keeps about 17 significant digits.
- SQL `NULL` inside `ARRAY_CONSTRUCT` becomes JSON `null`; Snowflake keeps it
  apart as `undefined`.
- The conversion of a `VARIANT` in a comparison relies on knowing that the
  operand is one. That is followed through tables, views, CTEs, subqueries
  and `FLATTEN`; where it cannot be, the comparison fails rather than
  compares wrongly.
- An unaliased path is named after sqlglot's rendering (`GET_PATH(V, 'a')`),
  where Snowflake names it `V:a`.
- `$1` works in a `SELECT`, for a table, view, CTE, subquery, `VALUES` or
  `FLATTEN`; not in `UPDATE` or `DELETE`.
- `CREATE TABLE ... CLONE` copies the rows; `CLONE` of a schema or database,
  and of a table in another database, is not supported.

## Development

```sh
uv run pytest        # runs the real Snowflake connector against the emulator
uv run pytest tests/test_conformance.py   # only the corpus in tests/conformance
uv run ruff check .
uv run ruff format .
```

## Licence and trademarks

Apache-2.0. This project is not affiliated with or endorsed by Snowflake Inc.
