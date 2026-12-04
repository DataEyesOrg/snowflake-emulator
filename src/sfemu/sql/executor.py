"""Runs one Snowflake statement for a session.

Statements are dispatched on their sqlglot type. Anything not listed here is
rejected with Snowflake's "Unsupported feature" error rather than handed to
DuckDB, so a statement never passes locally by accident.
"""

from __future__ import annotations

import contextlib
import copy
import datetime as dt
import itertools
import json
import re
import threading
import uuid
import warnings
from collections import OrderedDict
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from decimal import Decimal
from functools import partial
from typing import Any

import duckdb
import pyarrow as pa
import sqlglot
from sqlglot import exp

from sfemu import errors, files
from sfemu.arrow import ipc_stream, snowflake_table
from sfemu.engine import (
    DEFAULT_SCHEMA,
    FOREIGN_KEY,
    PRIMARY_KEY,
    UNIQUE,
    Constraint,
    Engine,
    TableKey,
    quote,
)
from sfemu.errors import SnowflakeError
from sfemu.sequences import FUNCTION as NEXTVAL
from sfemu.session import DEFAULT_PARAMETERS, Session
from sfemu.sql import functions, metadata, semi, staging, translate, variables
from sfemu.stages import Location, StagedFile
from sfemu.types import Column, column_from_duckdb, encode_value, fixed_column, text_column

# Statement type ids as Snowflake reports them. Drivers classify by family
# (the top hex digit), so the family is what has to be right.
SELECT = 0x1000
INSERT = 0x3100
UPDATE = 0x3200
DELETE = 0x3300
MERGE = 0x3500
MULTI_STATEMENT = 0xA000
COPY = 0x3600
SET = 0x4000
ALTER_SESSION = 0x4100
USE = 0x4300
TRANSACTION = 0x5000
LIST = 0x4900
DDL = 0x6000
GET = 0x7000
PUT = 0x7100
REMOVE = 0x7200

# Result formats a driver can ask for; SELECT answers in the requested one,
# everything else stays JSON (drivers read DML row counts from the rowset).
ARROW = "arrow"
JSON = "json"

_SUCCESS = "Statement executed successfully."
# Statements that end the open transaction, as DDL does in Snowflake. ALTER
# SESSION is an Alter too, and harmless here: it is not transactional anyway.
_DDL_STATEMENTS = (exp.Create, exp.Drop, exp.TruncateTable, exp.Alter, exp.Comment)
# DML statements with their statement type id and row-count columns.
_DML: list[tuple[type[exp.Expression], int, list[str]]] = [
    (exp.Insert, INSERT, ["number of rows inserted"]),
    (exp.Update, UPDATE, ["number of rows updated", "number of multi-joined rows updated"]),
    (exp.Delete, DELETE, ["number of rows deleted"]),
]
_RELATION_KINDS = {"TABLE": "Table", "VIEW": "View"}
# Results are dropped after this many statements; drivers fetch them right
# after the query, so this only bounds memory.
_KEPT_RESULTS = 256


@dataclass
class ResultChunk:
    """One downloadable part of a large result, served behind its chunk URL."""

    row_count: int
    arrow: bytes | None = None  # an Arrow IPC stream, when the result is Arrow
    rows: list[list[str | None]] | None = None  # JSON-encoded rows otherwise


@dataclass
class QueryResult:
    columns: list[Column]
    rows: list[list[str | None]]
    statement_type_id: int
    query_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    total: int | None = None
    arrow: bytes | None = None  # the inline first chunk, as an Arrow IPC stream
    chunks: list[ResultChunk] = field(default_factory=list)
    bind_count: int = 0
    # The per-statement results of a multi-statement request, which itself
    # answers with a one-line status; drivers fetch these by query id.
    children: list[QueryResult] = field(default_factory=list)
    # Whether a driver may send this statement once with a column of values per
    # bind; drivers ask with a describe-only request before executemany().
    array_bind_supported: bool = False
    # What RESULT_SCAN reads back: the values as DuckDB returned them, as an
    # Arrow table or as rows, and the DuckDB type of every column. A result
    # with neither is read back from its encoded rows.
    source: pa.Table | None = None
    values: list[Any] | None = None
    types: list[str] | None = None
    # What a PUT or a GET tells the driver about the transfer it is to make.
    transfer: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.total is None:
            self.total = len(self.rows)


class ResultStore:
    """Results of recent statements, by query id.

    Drivers come back for them: for the chunks of a large result, for each
    statement of a multi-statement request, or when asked for the result of
    an earlier query. RESULT_SCAN reads them too. The oldest are dropped;
    Snowflake keeps them a day.
    """

    def __init__(self, capacity: int = _KEPT_RESULTS) -> None:
        self._capacity = capacity
        self._lock = threading.Lock()
        self._results: OrderedDict[str, QueryResult] = OrderedDict()

    def add(self, result: QueryResult) -> None:
        with self._lock:
            for kept in (result, *result.children):
                self._results[kept.query_id] = kept
            while len(self._results) > self._capacity:
                self._results.popitem(last=False)

    def get(self, query_id: str) -> QueryResult | None:
        with self._lock:
            return self._results.get(query_id)

    def chunk(self, query_id: str, index: int) -> ResultChunk | None:
        result = self.get(query_id)
        if result is None or not 0 <= index < len(result.chunks):
            return None
        return result.chunks[index]


def _dml_shape(statement: exp.Expression) -> tuple[int, list[str]] | None:
    for kind, type_id, names in _DML:
        if isinstance(statement, kind):
            return type_id, names
    return None


def _rows_result(columns: list[Column], rows: list[list[Any]]) -> QueryResult:
    """A result set built in Python; SHOW and DESCRIBE always answer in JSON."""
    encoded = [
        [encode_value(value, column) for value, column in zip(row, columns, strict=True)]
        for row in rows
    ]
    return QueryResult(columns, encoded, SELECT, values=rows)


@contextlib.contextmanager
def _atomic(session: Session) -> Iterator[None]:
    """All or nothing: a transaction of our own, unless the session has one open."""
    if session.in_transaction:
        yield
        return
    session.cursor.execute("BEGIN")
    try:
        yield
    except BaseException:
        session.cursor.execute("ROLLBACK")
        raise
    session.cursor.execute("COMMIT")


def _is_grant(statement: exp.Expression) -> bool:
    if isinstance(statement, exp.Grant | exp.Revoke):
        return True
    return isinstance(statement, exp.Command) and str(statement.this).upper() in ("GRANT", "REVOKE")


def _pop_overwrite(session: Session, statement: exp.Expression) -> str | None:
    """Turn INSERT OVERWRITE into a plain INSERT; return the DELETE to run before it.

    The source query is read before the target is emptied in Snowflake. DuckDB
    reads it after the DELETE, in the same transaction, so an INSERT OVERWRITE
    that selects from its own target is refused rather than answered wrongly.
    """
    if not isinstance(statement, exp.Insert) or not statement.args.get("overwrite"):
        return None
    statement.set("overwrite", False)
    target = statement.this.this if isinstance(statement.this, exp.Schema) else statement.this
    key = _qualify(session, target)
    source = statement.expression
    if source is not None and any(
        _qualify(session, table) == key for table in translate.relations(source)
    ):
        raise errors.unsupported("INSERT OVERWRITE from the target table")
    return "DELETE FROM {}.{}.{}".format(*(quote(part) for part in key))


def _is_drop_primary_key(action: exp.Expression) -> bool:
    # sqlglot keeps this ALTER TABLE action as raw text.
    if not isinstance(action, exp.Command):
        return False
    words = f"{action.this} {action.expression or ''}".upper().split()
    return words == ["DROP", "PRIMARY", "KEY"]


def _constraint_name() -> str:
    return f"SYS_CONSTRAINT_{uuid.uuid4()}"


_KEY_CONSTRAINTS = (exp.PrimaryKeyColumnConstraint, exp.UniqueColumnConstraint)
_TABLE_CONSTRAINTS = (exp.Constraint, exp.PrimaryKey, exp.ForeignKey, *_KEY_CONSTRAINTS)
Qualify = Callable[[exp.Table], TableKey]


def _reference(reference: exp.Expression | None, qualify: Qualify) -> dict[str, Any]:
    """The table, and the columns if named, that a REFERENCES clause points at."""
    target = reference.this if reference is not None else None
    columns: list[str] = []
    if isinstance(target, exp.Schema):
        columns = [column.name for column in target.expressions]
        target = target.this
    if not isinstance(target, exp.Table):
        return {}
    return {"references": qualify(target), "referenced_columns": columns}


def _table_constraint(item: exp.Expression, qualify: Qualify) -> Constraint | None:
    """A table-level PRIMARY KEY, UNIQUE or FOREIGN KEY, named by CONSTRAINT or not."""
    named = isinstance(item, exp.Constraint)
    name = (item.name if named else "") or _constraint_name()
    for body in item.expressions if named else [item]:
        if isinstance(body, exp.PrimaryKey):
            return Constraint(PRIMARY_KEY, name, [column.name for column in body.expressions])
        if isinstance(body, exp.UniqueColumnConstraint) and isinstance(body.this, exp.Schema):
            return Constraint(UNIQUE, name, [column.name for column in body.this.expressions])
        if isinstance(body, exp.ForeignKey):
            columns = [column.name for column in body.expressions]
            target = _reference(body.args.get("reference"), qualify)
            return Constraint(FOREIGN_KEY, name, columns, **target)
    return None


def _pop_column_constraints(column: exp.ColumnDef, qualify: Qualify) -> list[Constraint]:
    """Strip PRIMARY KEY, UNIQUE and REFERENCES from a column and return them.

    Snowflake records these constraints and does not enforce them, DuckDB
    would. A primary key column is NOT NULL, which both do enforce.
    """
    found = []
    foreign_key_name = ""
    for constraint in list(column.args.get("constraints") or []):
        kind = constraint.kind
        name = constraint.name or _constraint_name()
        if isinstance(kind, exp.PrimaryKeyColumnConstraint):
            found.append(Constraint(PRIMARY_KEY, name, [column.name]))
            constraint.set("kind", exp.NotNullColumnConstraint())
            constraint.set("this", None)
            continue
        if isinstance(kind, exp.UniqueColumnConstraint):
            found.append(Constraint(UNIQUE, name, [column.name]))
        elif isinstance(kind, exp.ForeignKey):
            # CONSTRAINT name FOREIGN KEY REFERENCES ...: the name comes first.
            foreign_key_name = constraint.name
        elif isinstance(kind, exp.Reference):
            name = foreign_key_name or name
            found.append(Constraint(FOREIGN_KEY, name, [column.name], **_reference(kind, qualify)))
        else:
            continue
        constraint.pop()
    return found


def _pop_constraints(statement: exp.Create, qualify: Qualify) -> list[Constraint]:
    """Strip the key constraints of a CREATE TABLE and return them."""
    schema = statement.this
    if not isinstance(schema, exp.Schema):
        return []  # CREATE TABLE ... AS SELECT without a column list
    found: list[Constraint] = []
    columns: dict[str, exp.ColumnDef] = {}
    for item in list(schema.expressions):
        if isinstance(item, exp.ColumnDef):
            columns[item.name] = item
            found += _pop_column_constraints(item, qualify)
        elif isinstance(item, _TABLE_CONSTRAINTS):
            constraint = _table_constraint(item, qualify)
            if constraint is not None:
                found.append(constraint)
            item.pop()
    for constraint in found:
        for name in constraint.columns if constraint.kind == PRIMARY_KEY else []:
            column = columns.get(name)
            if column is not None and not column.find(exp.NotNullColumnConstraint):
                not_null = exp.ColumnConstraint(kind=exp.NotNullColumnConstraint())
                column.append("constraints", not_null)
    return found


def _pop_temporary(statement: exp.Create) -> bool:
    """Remove TEMPORARY from a CREATE TABLE and say whether it was there."""
    properties = statement.args.get("properties")
    found = False
    for prop in list(properties.expressions) if properties else []:
        if isinstance(prop, exp.TemporaryProperty):
            prop.pop()
            found = True
    return found


def _comment_sql(kind: str, target: str, text: str | None) -> str:
    literal = "NULL" if not text else "'" + text.replace("'", "''") + "'"
    return f"COMMENT ON {kind} {target} IS {literal}"


def _set_comment(kind: str, action: exp.AlterSet) -> str:
    """The comment of ALTER ... SET COMMENT = '...'; nothing else can be SET yet."""
    comment = action.find(exp.SchemaCommentProperty)
    if comment is None or len(list(action.find_all(exp.Property))) != 1:
        raise errors.unsupported(f"ALTER {kind} SET")
    return comment.this.name


def _status(message: str, statement_type_id: int) -> QueryResult:
    return QueryResult([text_column("status", nullable=False)], [[message]], statement_type_id)


class Executor:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine
        self.results = ResultStore()

    def execute(
        self,
        session: Session,
        sql: str,
        bindings: dict[str, Any] | None = None,
        *,
        describe_only: bool = False,
        statement_count: int | None = None,
    ) -> QueryResult:
        """Run the SQL text of one request.

        ``statement_count`` is the request's MULTI_STATEMENT_COUNT: how many
        statements the text must hold, or 0 for any number. Without it the
        session's parameter decides, and that defaults to exactly one. With
        ``describe_only`` nothing runs and only the result columns come back.
        """
        statements = translate.parse(sql)
        if not statements:
            raise SnowflakeError("000900", "42601", "SQL compilation error:\nEmpty SQL statement.")
        if statement_count is None:
            statement_count = _statement_count(session)
        if statement_count not in (0, len(statements)):
            raise SnowflakeError(
                "000008",
                "0A000",
                f"Actual statement count {len(statements)} "
                f"did not match the desired statement count {statement_count}.",
            )
        with session.lock:
            self._drop_scratch(session)
            try:
                if len(statements) == 1:
                    return self._execute_one(session, statements[0], bindings, describe_only)
                return self._execute_many(session, statements, bindings, describe_only)
            except duckdb.Error as exc:
                raise errors.from_duckdb(exc) from exc

    def _execute_one(
        self,
        session: Session,
        statement: exp.Expression,
        bindings: dict[str, Any] | None,
        describe_only: bool,
    ) -> QueryResult:
        binds = translate.bind_count(statement)
        rows = _bind_rows(bindings)
        if describe_only:
            result = self._describe_only(session, statement, binds)
        elif rows is None:
            result = self._dispatch(session, statement, _bind_values(bindings))
        else:
            result = self._dispatch_rows(session, statement, rows)
        result.bind_count = binds
        result.array_bind_supported = isinstance(statement, exp.Insert)
        if not describe_only:
            self._remember(session, result)
        return result

    def _remember(self, session: Session, result: QueryResult) -> None:
        """Keep a finished statement's result and note it in the session's history."""
        self.results.add(result)
        session.query_ids.append(result.query_id)

    def _execute_many(
        self,
        session: Session,
        statements: list[exp.Expression],
        bindings: dict[str, Any] | None,
        describe_only: bool,
    ) -> QueryResult:
        """A multi-statement request: run the statements in order, keep every result.

        As on Snowflake, a failing statement fails the request, and whatever
        ran before it stays done.
        """
        if describe_only:
            raise errors.unsupported("describe of a multi-statement request")
        if _bind_rows(bindings) is not None:
            raise errors.unsupported("array bind in a multi-statement request")
        params = _bind_values(bindings)  # consumed left to right, statement by statement
        children = []
        for statement in statements:
            binds = translate.bind_count(statement)
            child = self._dispatch(session, statement, params[:binds])
            child.bind_count = binds
            params = params[binds:]
            children.append(child)
            self._remember(session, child)  # the next statement may RESULT_SCAN it
        parent = _status("Multiple statements executed successfully.", MULTI_STATEMENT)
        parent.columns = [text_column("multiple statement execution", nullable=False)]
        parent.children = children
        self.results.add(parent)
        return parent

    def _describe_only(
        self, session: Session, statement: exp.Expression, binds: int
    ) -> QueryResult:
        """The columns a statement would return, without running it."""
        statement = variables.substitute(statement, session.variables)
        if isinstance(statement, exp.Query):
            # Zero rows of the query give DuckDB's column types; the binds have
            # no values yet, so they are described as NULLs.
            translate.name_projections(statement)
            probe = exp.select("*").from_(statement.subquery("_describe")).limit(0)
            self._run(session, probe, [None] * binds)
            description = session.cursor.description
            columns = [column_from_duckdb(d[0], d[1]) for d in description]
            return QueryResult(columns, [], SELECT, total=0)
        dml = _dml_shape(statement)
        if dml is not None:
            type_id, names = dml
            self._check(session, statement)
            columns = [fixed_column(name, nullable=False) for name in names]
            return QueryResult(columns, [], type_id, total=0)
        return QueryResult([text_column("status", nullable=False)], [], DDL, total=0)

    def _dispatch_rows(
        self, session: Session, statement: exp.Expression, rows: list[list]
    ) -> QueryResult:
        """An array bind: run a DML statement once per row of bind values."""
        statement = variables.substitute(statement, session.variables)
        dml = _dml_shape(statement)
        if dml is None:
            raise errors.unsupported(f"array bind for {_describe(statement)}")
        type_id, names = dml
        self._check(session, statement)
        truncate = _pop_overwrite(session, statement)
        sql = self._compile(session, statement)[0]
        cursor = session.cursor
        affected = 0
        with _atomic(session):
            if truncate:
                cursor.execute(truncate)
            for row in rows:
                affected += cursor.execute(sql, row).fetchone()[0]
        counts = [str(affected)] + ["0"] * (len(names) - 1)
        columns = [fixed_column(name, nullable=False) for name in names]
        return QueryResult(columns, [counts], type_id)

    def _dispatch(self, session: Session, statement: exp.Expression, params: list) -> QueryResult:
        params = variables.bind_identifiers(statement, params)
        statement = variables.substitute(statement, session.variables)
        if isinstance(statement, exp.Query):
            return self._query(session, statement, params)
        dml = _dml_shape(statement)
        if dml is not None:
            return self._dml(session, statement, params, *dml)
        if isinstance(statement, _DDL_STATEMENTS):
            self._commit_before_ddl(session)
        if isinstance(statement, exp.Create):
            return self._create(session, statement, params)
        if isinstance(statement, exp.Drop):
            return self._drop(session, statement)
        if isinstance(statement, exp.TruncateTable):
            self._run(session, statement, params)
            return _status(_SUCCESS, DDL)
        if isinstance(statement, exp.Use):
            return self._use(session, statement)
        if isinstance(statement, exp.Set):
            return self._set(session, statement, params)
        if isinstance(statement, exp.Copy):
            return self._copy_into(session, statement, params)
        if isinstance(statement, exp.Put):
            transfer = staging.put(self._engine, session, statement)
            return QueryResult(staging.TRANSFER_COLUMNS, [], PUT, transfer=transfer)
        if isinstance(statement, exp.ListStage):
            listed = _rows_result(*staging.list_files(self._engine, session, statement))
            listed.statement_type_id = LIST
            return listed
        if isinstance(statement, exp.Alter) and statement.args.get("kind") == "SESSION":
            return self._alter_session(session, statement)
        if isinstance(statement, exp.Alter) and statement.args.get("kind") in _RELATION_KINDS:
            return self._alter(session, statement)
        if isinstance(statement, exp.Merge):
            return self._merge(session, statement, params)
        if isinstance(statement, exp.Show):
            return self._show(session, statement)
        if isinstance(statement, exp.Describe):
            return self._describe_relation(session, statement)
        if isinstance(statement, exp.Comment):
            return self._comment(session, statement)
        if _is_grant(statement):
            # There is no access control yet: every role may do everything.
            return _status(_SUCCESS, DDL)
        if isinstance(statement, exp.Command):
            # Statements sqlglot keeps as raw text.
            head, rest = str(statement.this).upper(), str(statement.expression or "")
            if head == "SHOW" and rest.split()[:1] and rest.split()[0].upper() == "GRANTS":
                return _rows_result(metadata.GRANTS, [])
            if head == "SHOW" and rest.split()[:1] and rest.split()[0].upper() == "VARIABLES":
                return _rows_result(*self._show_variables(session, f"SHOW {rest}"))
            if head == "GET":
                transfer = staging.get(self._engine, session, rest)
                return QueryResult(staging.TRANSFER_COLUMNS, [], GET, transfer=transfer)
            if head in ("REMOVE", "RM"):
                removed = _rows_result(
                    *staging.remove(self._engine, session, statement.expression.name)
                )
                removed.statement_type_id = REMOVE
                return removed
            if head == "EXPLAIN":
                return self._explain(session, statement.expression.name, params)
            if head == "ALTER" and rest.split()[:1] and rest.split()[0].upper() == "SEQUENCE":
                self._commit_before_ddl(session)
                return self._alter_sequence(session, rest)
            if head == "ALTER":
                self._commit_before_ddl(session)
                return self._alter_column_comments(session, f"ALTER {rest}")
            if head == "SHOW" and rest.split()[:1] and rest.split()[0].upper() == "PARAMETERS":
                return _rows_result(*self._show_parameters(session, f"SHOW {rest}"))
        if isinstance(statement, exp.Transaction | exp.Commit | exp.Rollback):
            return self._transaction(session, statement)
        unset = variables.unset_names(statement)
        if unset is not None:
            for name in unset:
                session.variables.pop(name, None)
            return _status(_SUCCESS, SET)
        raise errors.unsupported(_describe(statement))

    # Queries and DML -------------------------------------------------------

    def _run(
        self,
        session: Session,
        statement: exp.Expression,
        params: list,
        creating: exp.Table | None = None,
    ) -> list[str | None] | None:
        """Check and run a statement; return the kinds of its result columns, if known."""
        self._check(session, statement, creating)
        sql, kinds = self._compile(session, statement)
        session.cursor.execute(sql, params)
        return kinds

    def _clone(
        self, session: Session, source: exp.Table, key: tuple[str, str, str], replaced: bool
    ) -> None:
        """CREATE TABLE ... CLONE: a copy of the table, its rows and what is kept about it."""
        if self._kind(session, source) != "TABLE":
            raise errors.object_not_found(
                f"Table '{source.name}' does not exist or not authorized."
            )
        origin = _qualify(session, source)
        if origin == key:
            raise errors.unsupported("CREATE OR REPLACE TABLE ... CLONE of the table itself")
        if origin[0] != key[0]:
            # DuckDB cannot write to two databases in one transaction.
            raise errors.unsupported("CREATE TABLE ... CLONE from another database")
        engine = self._engine
        with _atomic(session):
            if replaced:
                session.cursor.execute(f"DROP TABLE {'.'.join(quote(part) for part in key)}")
            self._copy(session, "TABLE", origin, key)
        engine.forget(key)
        engine.set_column_kinds(key, engine.column_kinds.get(origin, {}))
        for constraint in engine.constraints.get(origin, []):
            engine.add_constraint(key, copy.deepcopy(constraint))

    def _column_kinds_of(
        self, session: Session, statement: exp.Create, key: tuple[str, str, str]
    ) -> dict[str, str]:
        """The columns of a relation just created that are of a kind kept here."""
        found: dict[str, str] = {}
        if isinstance(statement.this, exp.Schema):
            for column in statement.this.expressions:
                if isinstance(column, exp.ColumnDef) and column.kind is not None:
                    found[column.name] = semi.type_kind(column.kind)
        like = statement.find(exp.LikeProperty)
        if like is not None and isinstance(like.this, exp.Table):
            found.update(self._engine.column_kinds.get(_qualify(session, like.this), {}))
        query = statement.expression
        renamed = [
            column.name
            for column in (statement.this.expressions if found == {} else [])
            if isinstance(statement.this, exp.Schema) and isinstance(column, exp.Identifier)
        ]
        if isinstance(query, exp.Query) and renamed:
            # CREATE ... (x, y) AS SELECT: the columns are the query's, in order.
            kinds = translate.compile(query, self._lookup(session))[1] or []
            if len(kinds) == len(renamed):
                found.update(zip(renamed, kinds, strict=True))
        elif isinstance(query, exp.Query):
            # CREATE ... AS SELECT: the kinds of the query's columns, by name.
            names = [
                name
                for (name,) in session.cursor.execute(
                    "SELECT column_name FROM duckdb_columns() WHERE database_name = ? "
                    "AND schema_name = ? AND table_name = ? "
                    "AND data_type IN ('JSON', 'TIMESTAMP WITH TIME ZONE')",
                    list(key),
                ).fetchall()
                if name not in found
            ]
            if names:
                found.update(translate.output_kinds(query, names, self._lookup(session)))
        return {name: kind for name, kind in found.items() if kind in semi.RECORDED}

    def _compile(
        self, session: Session, statement: exp.Expression
    ) -> tuple[str, list[str | None] | None]:
        """DuckDB SQL for a statement as this session, with its catalog and formats, sees it."""
        return translate.compile(statement, self._lookup(session), _output_formats(session))

    def _lookup(self, session: Session) -> semi.Lookup:
        """How the SQL rewrites learn the kinds of a table's columns: from the catalog."""

        def columns(table: exp.Table) -> dict[str, str | None] | None:
            database, schema, name = _qualify(session, table)
            if database is None or schema is None:
                return None
            found = session.cursor.execute(
                "SELECT column_name, data_type FROM duckdb_columns() "
                "WHERE database_name = ? AND schema_name = ? AND table_name = ? "
                "ORDER BY column_index",
                [database, schema, name],
            ).fetchall()
            kinds = {column: _column_kind(data_type) for column, data_type in found}
            for column, kind in self._engine.column_kinds.get((database, schema, name), {}).items():
                if kinds.get(column) == semi.RECORDED[kind]:
                    kinds[column] = kind
            return kinds or None

        return columns

    def _check(
        self, session: Session, statement: exp.Expression, creating: exp.Table | None = None
    ) -> None:
        """Everything that must hold before a statement may reach DuckDB."""
        functions.drop_dual(statement)
        self._expand_stage_scans(session, statement)
        self._require_namespace(session, statement)
        _resolve_last_query_id(session, statement)
        translate.check_supported(statement)
        self._resolve_sequences(session, statement)
        _resolve_context_functions(session, statement)
        for table in translate.relations(statement):
            if table is creating or _is_scratch(table):
                continue
            if self._kind(session, table) is None:
                raise errors.object_not_found(
                    f"Object '{table.name}' does not exist or not authorized."
                )
        # Both replace what they find with DuckDB names the checks would reject.
        metadata.expand_information_schema(
            statement, session.database, self._engine.started, self._engine.column_kinds
        )
        self._expand_result_scans(session, statement)

    def _resolve_sequences(self, session: Session, statement: exp.Expression) -> None:
        """Turn ``seq.NEXTVAL`` and identity columns into calls for the sequence's next value."""
        sequences = self._engine.sequences
        sources: set[str] | None = None
        for column in list(statement.find_all(exp.Column)):
            if column.name != "NEXTVAL" or not column.table:
                continue
            key = (
                column.catalog or session.database,
                column.db or session.schema,
                column.table,
            )
            found = sequences.get(key) if None not in key else None
            if found is None:
                if sources is None:
                    sources = {table.alias_or_name for table in statement.find_all(exp.Table)}
                    sources |= {alias.name for alias in statement.find_all(exp.TableAlias)}
                if column.table in sources and not column.db:
                    continue  # a column that happens to be called NEXTVAL
                raise errors.object_not_found(
                    f"Object '{column.table}' does not exist or not authorized."
                )
            call: exp.Expression = _next_value(found.id)
            if isinstance(column.parent, exp.Select) and column.arg_key == "expressions":
                call = exp.alias_(call, exp.to_identifier("NEXTVAL", quoted=True))
            column.replace(call)
        for definition in statement.find_all(exp.ColumnDef):
            for constraint in definition.args.get("constraints") or []:
                kind = constraint.kind
                if isinstance(kind, exp.AutoIncrementColumnConstraint):
                    identity = sequences.identity()
                elif isinstance(kind, exp.GeneratedAsIdentityColumnConstraint):
                    identity = sequences.identity(
                        _whole(kind.args.get("start"), 1),
                        _whole(kind.args.get("increment"), 1),
                        bool(kind.args.get("order")),
                    )
                else:
                    continue
                constraint.set("kind", exp.DefaultColumnConstraint(this=_next_value(identity.id)))

    # Stages and COPY --------------------------------------------------------

    def _scratch_arrow(
        self, session: Session, names: list[str], types: list[str], table: pa.Table
    ) -> exp.Table:
        """A DuckDB temporary table of this session holding an Arrow table's values."""
        cursor = session.cursor
        name = f"sfemu_stage_{uuid.uuid4().hex}"
        staged = f"{name}_in"
        session.scratch.append(name)
        with contextlib.suppress(duckdb.Error):
            cursor.fetchall()  # see _scratch_table
        casts = [
            f"CAST(c{i} AS {kind}) AS {quote(column)}"
            for i, (column, kind) in enumerate(zip(names, types, strict=True))
        ]
        cursor.register(staged, table)
        try:
            cursor.execute(
                f"CREATE TEMP TABLE temp.main.{quote(name)} AS "
                f"SELECT {', '.join(casts)} FROM temp.main.{quote(staged)}"
            ).fetchall()
        finally:
            cursor.unregister(staged)
        return exp.table_(name, "main", "temp", quoted=True)

    def _read_staged(self, staged: StagedFile, options: dict[str, Any]) -> files.Records:
        try:
            return files.read(staged.name, staged.stored.read_bytes(), options)
        except ValueError as exc:
            raise SnowflakeError(
                "100016", "22000", f"Error in file '{staged.name}': {exc}"
            ) from exc

    def _expand_stage_scans(self, session: Session, statement: exp.Expression) -> None:
        """SELECT ... FROM @stage: read the staged files into a temporary table."""
        engine, started = self._engine, dt.datetime.now(dt.UTC)
        for node in list(statement.find_all(exp.TableFromRows)):
            call = translate.infer_schema(node)
            if call is None:
                continue
            given = {
                kwarg.this.name.upper(): kwarg.expression.name
                for kwarg in call.expressions
                if isinstance(kwarg, exp.Kwarg)
            }
            if "LOCATION" not in given or "FILE_FORMAT" not in given:
                raise errors.syntax_error("INFER_SCHEMA needs LOCATION => and FILE_FORMAT =>.")
            location = staging.locate(engine, session, given["LOCATION"])
            options = staging.format_options(
                engine, session, {"FORMAT_NAME": given["FILE_FORMAT"]}, location.stage
            )
            found = [
                (staged, staged.stored.read_bytes()) for staged in engine.stages.find(location)
            ]
            scratch = self._scratch_arrow(session, *staging.inferred_schema(found, options))
            if node.args.get("alias") is not None:
                scratch.set("alias", node.args["alias"].copy())
            node.replace(scratch)
        tables = [table for table in statement.find_all(exp.Table) if translate.is_stage(table)]
        if not tables:
            return
        for table in tables:
            location = staging.locate(engine, session, table.name)
            named, pattern = table.args.get("format"), table.args.get("pattern")
            given = {"FORMAT_NAME": named.name} if named is not None else None
            options = staging.format_options(engine, session, given, location.stage)
            found = engine.stages.find(location, pattern.name if pattern is not None else None)
            read = [(staged, self._read_staged(staged, options)) for staged in found]
            scan = staging.scan_table(read, _positions(statement), started)
            scratch = self._scratch_arrow(session, *scan)
            if table.args.get("alias") is not None:
                scratch.set("alias", table.args["alias"].copy())
            table.replace(scratch)

    def _copy_into(self, session: Session, statement: exp.Copy, params: list) -> QueryResult:
        """COPY INTO <table> FROM @stage, file by file."""
        engine = self._engine
        target, named_columns = statement.this, None
        if isinstance(target, exp.Schema):
            named_columns = [column.name for column in target.expressions]
            target = target.this
        if translate.is_stage(target):
            raise errors.unsupported("COPY INTO a stage")
        key = staging.key_of(session, target, "COPY INTO")
        if self._kind(session, target) != "TABLE":
            raise errors.object_not_found(f"Table '{key[2]}' does not exist or not authorized.")
        sources = statement.args.get("files") or []
        source = sources[0] if len(sources) == 1 else None
        query = source.this if isinstance(source, exp.Subquery) else None
        if query is not None:
            scanned = [table for table in query.find_all(exp.Table) if translate.is_stage(table)]
            if not isinstance(query, exp.Select) or len(scanned) != 1:
                raise errors.unsupported("COPY INTO from a query that does not read one stage")
            source = scanned[0]
        if source is None or not translate.is_stage(source):
            raise errors.unsupported("COPY INTO from anything but a stage")
        options = _copy_options(statement)
        if "VALIDATION_MODE" in options:
            raise errors.unsupported("COPY INTO with VALIDATION_MODE")
        location = staging.locate(engine, session, source.name)
        named, pattern = source.args.get("format"), source.args.get("pattern")
        given = options.get("FILE_FORMAT") or (
            {"FORMAT_NAME": named.name} if named is not None else None
        )
        file_format = staging.format_options(engine, session, given, location.stage)
        pattern = options.get("PATTERN") or (pattern.name if pattern is not None else None)
        found = engine.stages.find(location, pattern)
        if options.get("FILES") is not None:
            base = location.path
            base += "/" if base and not base.endswith("/") else ""
            everything = {f.name: f for f in engine.stages.find(Location(location.stage, ""))}
            found = []
            for name in options["FILES"]:
                if base + str(name).lstrip("/") not in everything:
                    raise SnowflakeError(
                        "091016", "22000", f"Remote file '{base}{name}' was not found."
                    )
                found.append(everything[base + str(name).lstrip("/")])
        on_error = str(options.get("ON_ERROR", "ABORT_STATEMENT")).upper()
        history = engine.loaded.setdefault(key, {})
        stage = location.stage
        pending = [
            staged
            for staged in found
            if options.get("FORCE") or history.get((stage.id, staged.name)) != staged.md5
        ]
        if not pending:
            return _status("Copy executed with 0 files processed.", COPY)
        plan = _LoadPlan(
            target=target,
            columns=named_columns,
            described=metadata.describe(
                session.cursor, *key, [], engine.column_kinds, engine.sequences
            )[1],
            file_format=file_format,
            query=query,
            source=source,
            match=str(options.get("MATCH_BY_COLUMN_NAME", "NONE")).upper(),
            on_error=on_error,
            params=params,
            started=dt.datetime.now(dt.UTC),
        )
        rows = []
        with _atomic(session) if on_error == "ABORT_STATEMENT" else contextlib.nullcontext():
            for staged in pending:
                rows.append(self._load_file(session, plan, stage, staged))
        for staged, row in zip(pending, rows, strict=True):
            if row[1] in ("LOADED", "PARTIALLY_LOADED"):
                history[(stage.id, staged.name)] = staged.md5
                if options.get("PURGE"):
                    engine.stages.remove(stage, staged.name)
        result = _rows_result(metadata.COPY, rows)
        result.statement_type_id = COPY
        return result

    def _load_file(
        self, session: Session, plan: _LoadPlan, stage: Any, staged: StagedFile
    ) -> list[Any]:
        """Load one staged file; return its row of the COPY result."""
        name = staging.display_name(stage, staged)
        abort = plan.on_error == "ABORT_STATEMENT"
        try:
            records = self._read_staged(staged, plan.file_format)
        except SnowflakeError as failure:
            if abort:
                raise
            return [name, "LOAD_FAILED", 0, 0, 1, 1, failure.message, None, None, None]
        total = len(records.rows)
        offset = 1 if plan.file_format.get("PARSE_HEADER") else 0
        offset += int(plan.file_format.get("SKIP_HEADER") or 0)
        scan = staging.scan_table([(staged, records)], _positions(plan.query), plan.started)
        scratch = self._scratch_arrow(session, *scan)
        # The rows that cannot be loaded, by number, with what is wrong with them.
        bad: dict[int, str] = dict(_miscounted(plan, records))
        if bad and abort:
            first = min(bad)
            raise SnowflakeError(
                "100080", "22000", f"{bad[first]}\n  File '{name}', line {first + offset}"
            )
        insert = self._copy_insert(session, plan, records, scratch)
        self._check(session, insert)
        sql = self._compile(session, insert)[0]
        cursor = session.cursor

        def load(low: int, high: int) -> int:
            """Insert the rows numbered low to high; split around a row that fails."""
            try:
                return cursor.execute(sql, [*plan.params, low, high]).fetchone()[0]
            except duckdb.Error as exc:
                failure = errors.from_duckdb(exc)
                if abort:
                    raise SnowflakeError(
                        failure.code,
                        failure.sqlstate,
                        f"{failure.message}\n  File '{name}'",
                    ) from exc
                if session.in_transaction:
                    # DuckDB has aborted the transaction: nothing more can be loaded in it.
                    raise failure from exc
                if low == high or plan.on_error != "CONTINUE":
                    bad.setdefault(low, failure.message)
                    return 0
                middle = (low + high) // 2
                return load(low, middle) + load(middle + 1, high)

        loaded = 0
        try:
            if plan.on_error == "CONTINUE":
                edges = [0, *sorted(bad), total + 1]
                for before, after in itertools.pairwise(edges):
                    if after - before > 1:
                        loaded += load(before + 1, after - 1)
            elif not bad:
                loaded = load(1, total) if total else 0
        finally:
            with contextlib.suppress(duckdb.Error):
                cursor.execute(f"DROP TABLE IF EXISTS {scratch.sql(dialect=translate.DUCKDB)}")
        if not bad:
            return [name, "LOADED", total, loaded, 1, 0, None, None, None, None]
        first = min(bad)
        status = "PARTIALLY_LOADED" if loaded else "LOAD_FAILED"
        limit = total if plan.on_error == "CONTINUE" else 1
        seen = len(bad) if plan.on_error == "CONTINUE" else 1
        return [name, status, total, loaded, limit, seen, bad[first], first + offset, None, None]

    def _copy_insert(
        self, session: Session, plan: _LoadPlan, records: files.Records, scratch: exp.Table
    ) -> exp.Insert:
        """The INSERT that loads the rows of one file numbered from ? to ?."""
        rows = (
            exp.select("*")
            .from_(scratch)
            .where(
                exp.column(staging.ROW_NUMBER, quoted=True).between(
                    exp.Placeholder(), exp.Placeholder()
                )
            )
        )
        target = plan.target.sql(dialect=translate.SNOWFLAKE)
        if plan.query is not None:
            query = plan.query.copy()
            read = next(t for t in query.find_all(exp.Table) if translate.is_stage(t))
            alias = read.args.get("alias")
            read.replace(rows.subquery(alias.copy() if alias is not None else "_STAGED"))
            columns = [exp.to_identifier(name, quoted=True) for name in plan.columns or []]
            into = exp.Schema(this=plan.target.copy(), expressions=columns) if columns else None
            return exp.Insert(this=into or plan.target.copy(), expression=query)
        types = {row[0]: row[1] for row in plan.described}
        names = plan.columns or list(types)
        missing = [name for name in names if name not in types]
        if missing:
            raise SnowflakeError(
                "000904", "42000", f"SQL compilation error:\ninvalid identifier '{missing[0]}'"
            )
        values: dict[str, str] = {}
        if plan.match != "NONE":
            keys = records.header if records.header else _keys(records)
            fold = (lambda text: text) if plan.match == "CASE_SENSITIVE" else str.upper
            matched: dict[str, list[str]] = {}
            for position, found in enumerate(keys, start=1):
                column = next((name for name in names if fold(name) == fold(found)), None)
                if column is not None:
                    reads = f"GET($1, {_quoted(found)})" if records.variant else f"${position}"
                    matched.setdefault(column, []).append(reads)
            # Keys that differ in case only are one column: whichever a record has.
            values = {
                column: reads[0] if len(reads) == 1 else f"COALESCE({', '.join(reads)})"
                for column, reads in matched.items()
            }
            if not values:
                raise SnowflakeError(
                    "002063",
                    "42601",
                    "SQL compilation error:\nNo column of the file matches a column of the "
                    "table by name.",
                )
        elif records.variant:
            if len(names) != 1:
                raise SnowflakeError(
                    "002019",
                    "0A000",
                    f"SQL compilation error:\n{plan.file_format['TYPE']} file format can produce "
                    "one and only one column of type variant, object, or array. Load data into "
                    "separate columns using the MATCH_BY_COLUMN_NAME copy option or copy with "
                    "transformation.",
                )
            values[names[0]] = "$1"
        else:
            values = {name: f"${position}" for position, name in enumerate(names, start=1)}
        select = ", ".join(
            _converted(value, types[name], plan.file_format, records.variant)
            for name, value in values.items()
        )
        listed = ", ".join(quote(name) for name in values)
        sql = f"INSERT INTO {target} ({listed}) SELECT {select} FROM _STAGED"
        insert = translate.parse(sql)[0]
        staged = next(t for t in insert.find_all(exp.Table) if t.name == "_STAGED")
        staged.replace(rows.subquery("_STAGED"))
        return insert

    def _expand_result_scans(self, session: Session, statement: exp.Expression) -> None:
        """Point every RESULT_SCAN('<query id>') at a temporary table holding that result."""
        for scan in translate.result_scans(statement):
            arguments = scan.this.expressions
            if len(arguments) == 1 and isinstance(arguments[0], exp.Null):
                raise errors.query_not_found("NULL")  # LAST_QUERY_ID() with no such query
            if len(arguments) != 1 or not arguments[0].is_string:
                raise errors.unsupported("RESULT_SCAN of anything but a query id")
            result = self.results.get(arguments[0].name)
            if result is None:
                raise errors.query_not_found(arguments[0].name)
            table = exp.table_(self._scratch_table(session, result), "main", "temp", quoted=True)
            alias = scan.args.get("alias")
            if alias is not None:
                table.set("alias", alias.copy())
            scan.replace(table)

    def _scratch_table(self, session: Session, result: QueryResult) -> str:
        """Copy a kept result into a DuckDB temporary table of this session; return its name."""
        cursor = session.cursor
        name = f"sfemu_result_{uuid.uuid4().hex}"
        target = f"temp.main.{quote(name)}"
        session.scratch.append(name)
        names = [quote(column.name) for column in result.columns]
        types = result.types or [_duckdb_type(column) for column in result.columns]
        # DuckDB types an untyped NULL column as "NULL", which no table can have.
        types = ["VARCHAR" if kind == '"NULL"' else kind for kind in types]
        rows = result.values if result.values is not None else result.rows
        table = result.source if result.source is not None else _arrow_table(rows, len(names))
        if table is not None:
            # Arrow carries the values; the casts restore the exact DuckDB types.
            staged = f"{name}_in"
            # DuckDB will not register anything while the cursor's previous
            # statement (a BEGIN, a DDL) still has a result nobody read.
            with contextlib.suppress(duckdb.Error):
                cursor.fetchall()
            casts = [
                f"CAST(c{i} AS {kind}) AS {column}"
                for i, (column, kind) in enumerate(zip(names, types, strict=True))
            ]
            cursor.register(staged, table.rename_columns([f"c{i}" for i in range(len(names))]))
            try:
                cursor.execute(
                    f"CREATE TEMP TABLE {target} AS "
                    f"SELECT {', '.join(casts)} FROM temp.main.{quote(staged)}"
                ).fetchall()  # DuckDB refuses further work while a result is unread
                return name
            except duckdb.Error:
                if result.source is not None:
                    raise
                # Values Arrow guessed a type for that DuckDB cannot cast: go row by row.
            finally:
                cursor.unregister(staged)
        declared = ", ".join(f"{column} {kind}" for column, kind in zip(names, types, strict=True))
        cursor.execute(f"CREATE TEMP TABLE {target} ({declared})")
        if rows:
            marks = ", ".join("?" * len(names))
            cursor.executemany(f"INSERT INTO {target} VALUES ({marks})", rows)
        return name

    def _drop_scratch(self, session: Session) -> None:
        """Drop the RESULT_SCAN tables of earlier statements.

        Not inside a transaction: a rollback would bring a dropped table back
        with nobody left to drop it again.
        """
        if session.in_transaction:
            return
        kept = []
        for name in session.scratch:
            try:
                session.cursor.execute(f"DROP TABLE IF EXISTS temp.main.{quote(name)}")
            except duckdb.Error:
                kept.append(name)
        session.scratch = kept

    def _kind(self, session: Session, table: exp.Table) -> str | None:
        """'TABLE' or 'VIEW' if the session can see this relation, else None."""
        return self._engine.relation_kind(session.cursor, *_qualify(session, table))

    def _query(self, session: Session, statement: exp.Expression, params: list) -> QueryResult:
        translate.name_projections(statement)
        kinds = self._run(session, statement, params)
        cursor = session.cursor
        columns = [column_from_duckdb(d[0], d[1]) for d in cursor.description]
        types = [str(d[1]) for d in cursor.description]
        chunk_rows = _chunk_rows(session)
        as_arrow = _result_format(session) == ARROW
        # The result is taken off the cursor first: working out the kinds of
        # the columns below may query the catalog on the same cursor.
        if as_arrow:
            # Arrow output on a DB-API result copies once more than the
            # relational API would; that copy is the price of parameters.
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                raw = cursor.to_arrow_table()
        else:
            fetched = cursor.fetchall()
        if kinds is None and any(column.type in _HELD_AS for column in columns):
            # A star: the kinds are found by the names the columns came out under.
            named = translate.output_kinds(
                statement, [column.name for column in columns], self._lookup(session)
            )
            kinds = [named[column.name] for column in columns]
        if kinds is not None and len(kinds) == len(columns):
            # DuckDB holds every semi-structured value as JSON and every
            # instant alike; whether a column is an ARRAY, an OBJECT or a
            # TIMESTAMP_TZ is known from the statement.
            columns = [
                replace(column, type=kind.lower())
                if semi.RECORDED.get(kind, "").lower() == column.type
                else column
                for column, kind in zip(columns, kinds, strict=True)
            ]
        if as_arrow:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                table = snowflake_table(raw, columns)
            if table.num_rows == 0:
                # Snowflake sends an empty rowsetBase64 for an empty result and
                # lets rowtype describe the columns. A zero-row record batch
                # instead segfaults the 3.x / 4.x Python connectors in fetchall().
                return QueryResult(columns, [], SELECT, total=0, arrow=b"", source=raw, types=types)
            parts: list[pa.RecordBatch] = table.to_batches(max_chunksize=chunk_rows)
            arrow_chunks = [
                ResultChunk(row_count=batch.num_rows, arrow=ipc_stream([batch]))
                for batch in parts[1:]
            ]
            return QueryResult(
                columns,
                [],
                SELECT,
                total=table.num_rows,
                arrow=ipc_stream([parts[0]]),
                chunks=arrow_chunks,
                source=raw,
                types=types,
            )
        rows = [
            [encode_value(value, column) for value, column in zip(row, columns, strict=True)]
            for row in fetched
        ]
        first, rest = rows[:chunk_rows], rows[chunk_rows:]
        chunks = [
            ResultChunk(row_count=len(rest[i : i + chunk_rows]), rows=rest[i : i + chunk_rows])
            for i in range(0, len(rest), chunk_rows)
        ]
        return QueryResult(
            columns, first, SELECT, total=len(rows), chunks=chunks, values=fetched, types=types
        )

    def _dml(
        self,
        session: Session,
        statement: exp.Expression,
        params: list,
        statement_type_id: int,
        names: list[str],
    ) -> QueryResult:
        self._check(session, statement)
        truncate = _pop_overwrite(session, statement)
        sql = self._compile(session, statement)[0]
        with _atomic(session):
            if truncate:
                session.cursor.execute(truncate)
            affected = session.cursor.execute(sql, params).fetchone()[0]
        # Extra counters (multi-joined rows) are not tracked by DuckDB; report zero.
        counts = [str(affected)] + ["0"] * (len(names) - 1)
        columns = [fixed_column(name, nullable=False) for name in names]
        return QueryResult(columns, [counts], statement_type_id)

    # DDL -------------------------------------------------------------------

    def _create(self, session: Session, statement: exp.Create, params: list) -> QueryResult:
        kind = statement.kind
        target = statement.this.this if isinstance(statement.this, exp.Schema) else statement.this
        if_not_exists = bool(statement.args.get("exists"))
        replace = bool(statement.args.get("replace"))
        clone = statement.args.get("clone")
        if clone is not None and kind != "TABLE":
            raise errors.unsupported(f"CREATE {kind} ... CLONE")

        if kind == "DATABASE":
            name = target.name
            if self._engine.has_database(name):
                if if_not_exists:
                    return _status(f"{name} already exists, statement succeeded.", DDL)
                if not replace:
                    raise _already_exists(name)
                self._drop_database(session, name)
            self._engine.create_database(name)
            session.use(name, DEFAULT_SCHEMA)
            return _status(f"Database {name} successfully created.", DDL)

        if kind == "SCHEMA":
            database, name = _schema_target(session, target, "CREATE SCHEMA")
            if self._engine.has_schema(database, name):
                if if_not_exists:
                    return _status(f"{name} already exists, statement succeeded.", DDL)
                if not replace:
                    raise _already_exists(name)
                # Replacing a schema drops it together with its contents.
                session.cursor.execute(f"DROP SCHEMA {quote(database)}.{quote(name)} CASCADE")
                self._engine.forget_namespace(database, name)
            statement.set("replace", False)  # DuckDB has no CREATE OR REPLACE SCHEMA
            session.cursor.execute(translate.to_duckdb(statement))
            session.use(database, name)  # like CREATE DATABASE, this moves the session
            return _status(f"Schema {name} successfully created.", DDL)

        if kind in _RELATION_KINDS:
            self._require_namespace(session, statement)
            database, schema, name = _qualify(session, target)
            found = self._kind(session, target)
            if found and if_not_exists:
                return _status(f"{name} already exists, statement succeeded.", DDL)
            if found and not replace:
                raise _already_exists(name)
            if found and found != kind:
                raise SnowflakeError(
                    "002002",
                    "42710",
                    f"SQL compilation error:\nObject found is of type '{found}', "
                    f"not specified type '{kind}'.",
                )
            temporary = _pop_temporary(statement)
            qualify = partial(_qualify, session)
            constraints = _pop_constraints(statement, qualify) if kind == "TABLE" else []
            if kind == "VIEW" and translate.result_scans(statement):
                raise errors.unsupported("RESULT_SCAN in a view")
            if kind == "VIEW" and any(translate.is_stage(t) for t in statement.find_all(exp.Table)):
                raise errors.unsupported("a stage in a view")
            if kind == "VIEW":
                # Pin what the view reads to where it resolves now, as Snowflake
                # does; the definition then survives a move to another schema.
                for table in translate.relations(statement):
                    if table is not target:
                        resolved = _qualify(session, table)
                        table.set("catalog", exp.to_identifier(resolved[0], quoted=True))
                        table.set("db", exp.to_identifier(resolved[1], quoted=True))
            key = (database, schema, name)
            if clone is not None:
                self._clone(session, clone.this, key, replaced=bool(found))
            else:
                self._run(session, statement, params, creating=target)
                self._engine.forget(key)
                self._engine.set_column_kinds(key, self._column_kinds_of(session, statement, key))
            for constraint in constraints:
                self._engine.add_constraint(key, constraint)
            if temporary:
                session.temporary_tables.add(key)
            else:
                session.temporary_tables.discard(key)
            return _status(f"{_RELATION_KINDS[kind]} {name} successfully created.", DDL)

        if kind == "FILE FORMAT":
            key = staging.key_of(session, target, "CREATE FILE FORMAT")
            name = key[2]
            if not self._engine.has_schema(key[0], key[1]):
                raise errors.object_not_found(
                    f"Schema '{key[0]}.{key[1]}' does not exist or not authorized."
                )
            if self._engine.file_formats.get(key) is not None:
                if if_not_exists:
                    return _status(f"{name} already exists, statement succeeded.", DDL)
                if not replace:
                    raise _already_exists(name)
            properties = statement.args.get("properties")
            given = properties.expressions if properties is not None else []
            temporary = any(isinstance(prop, exp.TemporaryProperty) for prop in given)
            comment = statement.find(exp.SchemaCommentProperty)
            self._engine.file_formats.create(
                key,
                staging.property_values(given),
                temporary=temporary,
                comment=comment.this.name if comment is not None else None,
            )
            if temporary:
                session.temporary_formats.add(key)
            else:
                session.temporary_formats.discard(key)
            return _status(f"File format {name} successfully created.", DDL)

        if kind == "STAGE":
            key = staging.key_of(session, target, "CREATE STAGE")
            name = key[2]
            if not self._engine.has_schema(key[0], key[1]):
                raise errors.object_not_found(
                    f"Schema '{key[0]}.{key[1]}' does not exist or not authorized."
                )
            if self._engine.stages.named(key) is not None:
                if if_not_exists:
                    return _status(f"{name} already exists, statement succeeded.", DDL)
                if not replace:
                    raise _already_exists(name)
            created = self._engine.stages.create(key, **staging.create_stage(session, statement))
            if created.temporary:
                session.temporary_stages.add(key)
            else:
                session.temporary_stages.discard(key)
            return _status(f"Stage area {name} successfully created.", DDL)

        if kind == "SEQUENCE":
            self._require_namespace(session, statement)
            key = _qualify(session, target)
            name = key[2]
            if not self._engine.has_schema(key[0], key[1]):
                raise errors.object_not_found(
                    f"Schema '{key[0]}.{key[1]}' does not exist or not authorized."
                )
            sequences = self._engine.sequences
            if sequences.get(key) is not None:
                if if_not_exists:
                    return _status(f"{name} already exists, statement succeeded.", DDL)
                if not replace:
                    raise _already_exists(name)
            properties = statement.find(exp.SequenceProperties)
            given = properties.args if properties is not None else {}
            options = {str(option.name).upper() for option in given.get("options") or []}
            comment = statement.find(exp.SchemaCommentProperty)
            sequences.create(
                key,
                _whole(given.get("start"), 1),
                _whole(given.get("increment"), 1),
                "ORDER" in options,
                comment.this.name if comment is not None else None,
            )
            return _status(f"Sequence {name} successfully created.", DDL)

        raise errors.unsupported(f"CREATE {kind}")

    def _drop(self, session: Session, statement: exp.Drop) -> QueryResult:
        kind = statement.kind
        targets = statement.args.get("tables") or []
        if_exists = bool(statement.args.get("exists"))
        if len(targets) != 1 or not isinstance(targets[0], exp.Table):
            raise errors.unsupported(_describe(statement))
        target = targets[0]
        name = target.name

        if kind == "DATABASE":
            exists = self._engine.has_database(name)
            if exists:
                self._drop_database(session, name)
        elif kind == "SCHEMA":
            database, name = _schema_target(session, target, "DROP SCHEMA")
            exists = self._engine.has_schema(database, name)
            if exists:
                # Snowflake drops a schema together with its contents.
                statement.set("cascade", True)
                session.cursor.execute(translate.to_duckdb(statement))
                self._engine.forget_namespace(database, name)
                if (session.database, session.schema) == (database, name):
                    session.use(database, None)
        elif kind in _RELATION_KINDS:
            self._require_namespace(session, statement)
            exists = self._kind(session, target) == kind
            if exists:
                # Snowflake's CASCADE is about foreign keys; DuckDB's would also
                # drop the views that select from the table.
                statement.set("cascade", False)
                session.cursor.execute(translate.to_duckdb(statement))
                session.temporary_tables.discard(_qualify(session, target))
                self._engine.forget(_qualify(session, target))
        elif kind == "FILE FORMAT":
            key = staging.key_of(session, target, "DROP FILE FORMAT")
            exists = self._engine.file_formats.get(key) is not None
            self._engine.file_formats.drop(key)
            session.temporary_formats.discard(key)
        elif kind == "STAGE":
            key = staging.key_of(session, target, "DROP STAGE")
            exists = self._engine.stages.named(key) is not None
            self._engine.stages.drop(key)
            session.temporary_stages.discard(key)
        elif kind == "SEQUENCE":
            self._require_namespace(session, statement)
            key = _qualify(session, target)
            exists = self._engine.sequences.get(key) is not None
            self._engine.sequences.drop(key)
        else:
            raise errors.unsupported(f"DROP {kind}")

        if exists:
            return _status(f"{name} successfully dropped.", DDL)
        if if_exists:
            message = f"Drop statement executed successfully ({name} already dropped)."
            return _status(message, DDL)
        label = _RELATION_KINDS.get(kind, kind.capitalize())
        raise errors.object_not_found(f"{label} '{name}' does not exist or not authorized.")

    def _alter(self, session: Session, statement: exp.Alter) -> QueryResult:
        kind = statement.args["kind"]
        target = statement.this
        actions = statement.args.get("actions") or []
        self._require_namespace(session, statement)
        qualify = partial(_qualify, session)
        engine = self._engine
        key = _qualify(session, target)
        if self._kind(session, target) != kind:
            if statement.args.get("exists"):
                return _status(_SUCCESS, DDL)
            label = _RELATION_KINDS[kind]
            raise errors.object_not_found(f"{label} '{key[2]}' does not exist or not authorized.")
        relation = ".".join(quote(part) for part in key)
        cursor = session.cursor
        steps: list[Callable[[], Any]] = []
        for action in actions:
            if isinstance(action, exp.AlterRename):
                new_key = _qualify(session, action.this)
                if self._kind(session, action.this) is not None:
                    raise _already_exists(new_key[2])
                steps.append(partial(self._relocate, session, kind, key, new_key))
            elif isinstance(action, exp.SwapTable):
                other = _qualify(session, action.this)
                if kind != "TABLE" or self._kind(session, action.this) != "TABLE":
                    raise errors.object_not_found(
                        f"Table '{other[2]}' does not exist or not authorized."
                    )
                # Three moves through a name nobody else can be using.
                parked = (key[0], key[1], f"sfemu_swap_{uuid.uuid4().hex}")
                steps.append(partial(self._relocate, session, kind, key, parked))
                steps.append(partial(self._relocate, session, kind, other, key))
                steps.append(partial(self._relocate, session, kind, parked, other))
            elif isinstance(action, exp.AlterSet):
                sql = _comment_sql(kind, relation, _set_comment(kind, action))
                steps.append(partial(cursor.execute, sql))
            elif isinstance(action, exp.AlterColumn) and action.args.get("comment") is not None:
                column = f"{relation}.{quote(action.name)}"
                sql = _comment_sql("COLUMN", column, action.args["comment"].name)
                steps.append(partial(cursor.execute, sql))
            elif isinstance(action, exp.AddConstraint):
                # Recorded and never enforced; the table a foreign key names
                # is not looked up, so it need not exist yet.
                for item in action.expressions:
                    constraint = _table_constraint(item, qualify)
                    if constraint is not None:
                        steps.append(partial(engine.add_constraint, key, constraint))
            elif isinstance(action, exp.Drop) and action.args.get("kind") == "CONSTRAINT":
                # sqlglot keeps the constraint's name where a DROP keeps its tables.
                for dropped in action.args.get("tables") or []:
                    steps.append(partial(engine.drop_constraints, key, name=dropped.name))
            elif _is_drop_primary_key(action):
                steps.append(partial(engine.drop_constraints, key))
            elif isinstance(action, exp.ColumnDef | exp.Drop | exp.RenameColumn | exp.AlterColumn):
                # DuckDB runs one action per ALTER statement.
                if isinstance(action, exp.ColumnDef):
                    for constraint in _pop_column_constraints(action, qualify):
                        steps.append(partial(engine.add_constraint, key, constraint))
                    declared = semi.type_kind(action.kind) if action.kind is not None else None
                    if declared in semi.RECORDED:
                        added = {**engine.column_kinds.get(key, {}), action.name: declared}
                        steps.append(partial(engine.set_column_kinds, key, added))
                if isinstance(action, exp.Drop):
                    for dropped in action.args.get("tables") or []:
                        steps.append(partial(engine.drop_column, key, dropped.name))
                single = exp.Alter(this=target.copy(), kind=kind, actions=[action.copy()])
                translate.check_supported(single)
                self._resolve_sequences(session, single)
                steps.append(partial(cursor.execute, translate.to_duckdb(single)))
                if isinstance(action, exp.RenameColumn):
                    renamed = (action.this.name, action.args["to"].name)
                    steps.append(partial(engine.rename_column, key, *renamed))
            else:
                raise errors.unsupported(f"ALTER {kind} ... {action.key.upper()}")
        with _atomic(session):
            for step in steps:
                step()
        return _status(_SUCCESS, DDL)

    def _relocate(
        self,
        session: Session,
        kind: str,
        old: tuple[str, str, str],
        new: tuple[str, str, str],
    ) -> None:
        """Rename a table or view, moving it to another schema if the new name says so."""
        cursor = session.cursor
        old_name = ".".join(quote(part) for part in old)
        if old[:2] == new[:2]:
            cursor.execute(f"ALTER {kind} {old_name} RENAME TO {quote(new[2])}")
        elif old[0] != new[0]:
            # DuckDB cannot write to two databases in one transaction.
            raise errors.unsupported(f"ALTER {kind} RENAME TO another database")
        else:
            # DuckDB cannot move a relation between schemas: recreate it from
            # its own definition, copy the rows and comments, drop the original.
            if not self._engine.has_schema(new[0], new[1]):
                raise errors.object_not_found(
                    f"Schema '{new[1]}' does not exist or not authorized."
                )
            self._copy(session, kind, old, new)
            cursor.execute(f"DROP {kind} {old_name}")
        if old in session.temporary_tables:
            session.temporary_tables.discard(old)
            session.temporary_tables.add(new)
        self._engine.move_constraints(old, new)

    def _copy(
        self,
        session: Session,
        kind: str,
        old: tuple[str, str, str],
        new: tuple[str, str, str],
    ) -> None:
        """Create a table or view from the definition of another, rows and comments included."""
        cursor = session.cursor
        old_name = ".".join(quote(part) for part in old)
        new_name = ".".join(quote(part) for part in new)
        source, column = ("duckdb_tables()", "table_name")
        if kind == "VIEW":
            source, column = ("duckdb_views()", "view_name")
        where = f"database_name = ? AND schema_name = ? AND {column} = ?"
        definition, comment = cursor.execute(
            f"SELECT sql, comment FROM {source} WHERE {where}", list(old)
        ).fetchone()
        create = sqlglot.parse_one(definition, read=translate.DUCKDB)
        target = create.this.this if isinstance(create.this, exp.Schema) else create.this
        target.replace(exp.table_(new[2], db=new[1], catalog=new[0], quoted=True))
        cursor.execute(create.sql(dialect=translate.DUCKDB, identify=True))
        if kind == "TABLE":
            cursor.execute(f"INSERT INTO {new_name} SELECT * FROM {old_name}")
        if comment:
            cursor.execute(_comment_sql(kind, new_name, comment))
        comments = cursor.execute(
            "SELECT column_name, comment FROM duckdb_columns() "
            "WHERE database_name = ? AND schema_name = ? AND table_name = ? "
            "AND comment IS NOT NULL",
            list(old),
        ).fetchall()
        for column_name, text in comments:
            cursor.execute(_comment_sql("COLUMN", f"{new_name}.{quote(column_name)}", text))

    def _alter_column_comments(self, session: Session, sql: str) -> QueryResult:
        """ALTER TABLE t ALTER [COLUMN] a COMMENT '..', b COMMENT '..' — dbt's persist_docs."""
        tokens = translate.tokens(sql)
        kinds = [kind for kind, _ in tokens]
        unsupported = errors.unsupported("ALTER")
        drop_key = [text.upper() for _, text in tokens[-3:]] == ["DROP", "PRIMARY", "KEY"]
        if drop_key:
            tokens, kinds = [*tokens[:-3], ("ALTER", "")], [*kinds[:-3], "ALTER"]
        if kinds[:2] != ["ALTER", "TABLE"] or "ALTER" not in kinds[2:]:
            raise unsupported
        split = kinds.index("ALTER", 2)
        name_tokens = tokens[2:split]
        if_exists = [text.upper() for _, text in name_tokens[:2]] == ["IF", "EXISTS"]
        if if_exists:
            name_tokens = name_tokens[2:]
        name = "".join(quote(text) if kind == "IDENTIFIER" else text for kind, text in name_tokens)
        table = translate.parse(f"SELECT * FROM {name}")[0].find(exp.Table)
        if table is None or not isinstance(table.this, exp.Identifier):
            raise unsupported
        comments: list[tuple[str, str]] = []
        items = tokens[split + 1 :]
        while items:
            if items[0][0] == "COLUMN":
                items = items[1:]
            if len(items) < 3 or items[1][0] != "COMMENT" or "STRING" not in items[2][0]:
                raise unsupported
            (kind, column), _, (_, text) = items[:3]
            comments.append((column if kind == "IDENTIFIER" else column.upper(), text))
            items = items[3:]
            if items and items[0][0] != "COMMA":
                raise unsupported
            items = items[1:]
        if table.catalog is None and session.database is None:
            raise _no_current("database", "ALTER TABLE")
        database, schema, table_name = _qualify(session, table)
        if self._kind(session, table) is None:
            if if_exists:
                return _status(_SUCCESS, DDL)
            raise errors.object_not_found(f"Table '{table_name}' does not exist or not authorized.")
        if drop_key:
            self._engine.drop_constraints((database, schema, table_name))
            return _status(_SUCCESS, DDL)
        relation = f"{quote(database)}.{quote(schema)}.{quote(table_name)}"
        with _atomic(session):
            for column, text in comments:
                session.cursor.execute(_comment_sql("COLUMN", f"{relation}.{quote(column)}", text))
        return _status(_SUCCESS, DDL)

    def _comment(self, session: Session, statement: exp.Comment) -> QueryResult:
        kind = str(statement.args.get("kind") or "").upper()
        text = statement.expression.name if statement.expression is not None else None
        target = statement.this
        if kind in _RELATION_KINDS and isinstance(target, exp.Table):
            self._require_namespace(session, statement)
            found = self._kind(session, target)
            if found is None:
                if statement.args.get("exists"):
                    return _status(_SUCCESS, DDL)
                raise errors.object_not_found(
                    f"Object '{target.name}' does not exist or not authorized."
                )
            database, schema, name = _qualify(session, target)
            relation = f"{quote(database)}.{quote(schema)}.{quote(name)}"
            # Snowflake accepts COMMENT ON TABLE for a view; DuckDB wants the kind right.
            session.cursor.execute(_comment_sql(found, relation, text))
        elif kind == "COLUMN" and isinstance(target, exp.Column):
            parts = [part.name for part in target.parts]
            if len(parts) < 2:
                raise errors.syntax_error("COMMENT ON COLUMN needs a table name.")
            *table_parts, column = parts
            table = exp.to_table(".".join(quote(part) for part in table_parts))
            database, schema, name = _qualify(session, table)
            if self._kind(session, table) is None:
                if statement.args.get("exists"):
                    return _status(_SUCCESS, DDL)
                raise errors.object_not_found(f"Object '{name}' does not exist or not authorized.")
            relation = f"{quote(database)}.{quote(schema)}.{quote(name)}.{quote(column)}"
            session.cursor.execute(_comment_sql("COLUMN", relation, text))
        # Comments on schemas, databases and other objects are accepted and dropped:
        # DuckDB has nowhere to keep them.
        return _status(_SUCCESS, DDL)

    def _merge(self, session: Session, statement: exp.Merge, params: list) -> QueryResult:
        self._check(session, statement)
        whens = statement.args["whens"].expressions
        thens = [when.args.get("then") for when in whens]
        present = {
            "inserted": any(isinstance(then, exp.Insert) for then in thens),
            "updated": any(isinstance(then, exp.Update) for then in thens),
            "deleted": any(not isinstance(then, exp.Insert | exp.Update) for then in thens),
        }
        # DuckDB reports one total; Snowflake a count per kind of action taken.
        sql = self._compile(session, statement)[0] + " RETURNING merge_action"
        actions = [row[0] for row in session.cursor.execute(sql, params).fetchall()]
        tally = {
            "inserted": actions.count("INSERT"),
            "updated": actions.count("UPDATE"),
            "deleted": actions.count("DELETE"),
        }
        names = [name for name, used in present.items() if used]
        columns = [fixed_column(f"number of rows {name}", nullable=False) for name in names]
        return QueryResult(columns, [[str(tally[name]) for name in names]], MERGE)

    # Catalog views ---------------------------------------------------------

    def _show(self, session: Session, statement: exp.Show) -> QueryResult:
        columns, rows = metadata.show(
            session.cursor,
            statement,
            database=session.database,
            schema=session.schema,
            started=self._engine.started,
            constraints=self._engine.constraints,
            column_kinds=self._engine.column_kinds,
            sequences=self._engine.sequences,
            stages=self._engine.stages,
            file_formats=self._engine.file_formats,
        )
        return _rows_result(columns, rows)

    def _show_variables(self, session: Session, sql: str) -> metadata.Rows:
        """SHOW VARIABLES [LIKE '...']."""
        tokens = translate.tokens(sql)[2:]
        like = None
        if tokens:
            if len(tokens) != 2 or tokens[0][0] != "LIKE" or "STRING" not in tokens[1][0]:
                raise errors.syntax_error("SHOW VARIABLES takes a LIKE pattern and nothing else.")
            like = tokens[1][1]
        return metadata.show_variables(session.id, session.variables, like)

    def _show_parameters(self, session: Session, sql: str) -> metadata.Rows:
        """SHOW PARAMETERS [LIKE '...'] [IN SESSION]; other scopes are not kept."""
        tokens = translate.tokens(sql)[2:]
        like = None
        if tokens and tokens[0][0] == "LIKE":
            if len(tokens) < 2 or "STRING" not in tokens[1][0]:
                raise errors.syntax_error("SHOW PARAMETERS LIKE needs a pattern.")
            like, tokens = tokens[1][1], tokens[2:]
        scope = [text.upper() for _, text in tokens]
        if scope not in ([], ["IN", "SESSION"], ["FOR", "SESSION"]):
            raise errors.unsupported(f"SHOW PARAMETERS {' '.join(scope)}")
        return metadata.show_parameters(session.parameters, DEFAULT_PARAMETERS, like)

    def _describe_relation(self, session: Session, statement: exp.Describe) -> QueryResult:
        kind = str(statement.args.get("kind") or "TABLE").upper()
        target = statement.this
        if kind not in _RELATION_KINDS or not isinstance(target, exp.Table):
            raise errors.unsupported(f"DESCRIBE {kind}")
        self._require_namespace(session, statement)
        database, schema, name = _qualify(session, target)
        found = self._kind(session, target)
        # DESCRIBE TABLE also describes a view; DESCRIBE VIEW only views.
        if found is None or (kind == "VIEW" and found != "VIEW"):
            label = _RELATION_KINDS[kind]
            raise errors.object_not_found(f"{label} '{name}' does not exist or not authorized.")
        constraints = self._engine.constraints.get((database, schema, name), [])
        described = metadata.describe(
            session.cursor,
            database,
            schema,
            name,
            constraints,
            self._engine.column_kinds,
            self._engine.sequences,
        )
        return _rows_result(*described)

    def _drop_database(self, session: Session, name: str) -> None:
        if session.database == name:
            session.use(None, None)
        self._engine.drop_database(name)

    # Session state ---------------------------------------------------------

    def _use(self, session: Session, statement: exp.Use) -> QueryResult:
        target = statement.this
        name = target.name
        # A bare USE names a database, unless the name is qualified (db.schema).
        kind = "SCHEMA" if target.db else "DATABASE"
        if statement.args.get("kind") is not None:
            kind = statement.args["kind"].name.upper()
        if kind == "DATABASE":
            if not self._engine.has_database(name):
                raise _cannot_use()
            has_public = self._engine.has_schema(name, DEFAULT_SCHEMA)
            session.use(name, DEFAULT_SCHEMA if has_public else None)
        elif kind == "SCHEMA":
            database = target.db or session.database
            if database is None or not self._engine.has_schema(database, name):
                raise _cannot_use()
            session.use(database, name)
        elif kind == "WAREHOUSE":
            session.warehouse = name
        elif kind == "ROLE":
            session.role = name
        else:
            raise errors.unsupported(f"USE {kind}")
        return _status(_SUCCESS, USE)

    def _set(self, session: Session, statement: exp.Set, params: list) -> QueryResult:
        """SET a = <expr> or SET (a, b) = (<expr>, <expr>): session variables."""
        parsed = variables.assignments(statement)
        if parsed is None:
            raise errors.unsupported(_describe(statement))
        names, values = parsed
        # One query for all of them: every value is worked out before any is assigned.
        self._run(session, exp.select(*[value.copy() for value in values]), params)
        types = [str(d[1]) for d in session.cursor.description]
        row = session.cursor.fetchone()
        now = dt.datetime.now(dt.UTC)
        for name, value, kind in zip(names, row, types, strict=True):
            old = session.variables.get(name)
            created = old.created if old is not None else now
            session.variables[name] = variables.Variable(value, kind, created, now)
        return _status(_SUCCESS, SET)

    def _explain(self, session: Session, text: str, params: list) -> QueryResult:
        """EXPLAIN: the statement is compiled and bound, not run; the plan is a stub.

        Snowflake's plan describes its own engine, which is not there. What is
        true here as there is that a statement that does not compile fails.
        """
        found = _EXPLAIN_USING.match(text)
        form = found.group(1).upper() if found else "TABULAR"
        statements = translate.parse(text[found.end() :] if found else text)
        if len(statements) != 1:
            raise errors.syntax_error("EXPLAIN takes one statement.")
        statement = variables.substitute(statements[0], session.variables)
        if not isinstance(statement, exp.Query) and _dml_shape(statement) is None:
            raise errors.unsupported(f"EXPLAIN of {_describe(statement)}")
        outputs = ""
        if isinstance(statement, exp.Query):
            translate.name_projections(statement)
        self._check(session, statement)
        _pop_overwrite(session, statement)
        sql = self._compile(session, statement)[0]
        binds = translate.bind_count(statement)
        session.cursor.execute(f"EXPLAIN {sql}", (params + [None] * binds)[:binds]).fetchall()
        if isinstance(statement, exp.Query):
            probe = f"SELECT * FROM ({sql}) LIMIT 0"
            session.cursor.execute(probe, (params + [None] * binds)[:binds])
            outputs = ", ".join(d[0] for d in session.cursor.description)
            session.cursor.fetchall()
        stats = {"partitionsTotal": 0, "partitionsAssigned": 0, "bytesAssigned": 0}
        if form == "JSON":
            plan = {
                "GlobalStats": stats,
                "Operations": [[{"id": 0, "operation": "Result", "expressions": [outputs]}]],
            }
            return _rows_result([text_column("content")], [[json.dumps(plan)]])
        if form == "TEXT":
            lines = [
                "GlobalStats:",
                *[f"    {name}={value}" for name, value in stats.items()],
                "Operations:",
                f"1:0     ->Result  {outputs}  ",
            ]
            return _rows_result([text_column("content")], [["\n".join(lines)]])
        rows = [
            [None, None, None, "GlobalStats", None, None, None, 0, 0, 0],
            [1, 0, None, "Result", None, None, outputs, None, None, None],
        ]
        return _rows_result(metadata.EXPLAIN, rows)

    def _alter_sequence(self, session: Session, sql: str) -> QueryResult:
        """ALTER SEQUENCE: rename, a new step, the comment, the order."""
        found = _ALTER_SEQUENCE.match(sql)
        if found is None:
            raise errors.syntax_error("ALTER SEQUENCE: unexpected syntax.")
        sequences = self._engine.sequences
        key = _qualify(session, _named(found.group("name")))
        sequence = sequences.get(key) if None not in key else None
        if sequence is None:
            if found.group("exists"):
                return _status(_SUCCESS, DDL)
            raise errors.object_not_found(f"Sequence '{key[2]}' does not exist or not authorized.")
        action, rest = found.group("action").upper().split()[0], found.group("rest")
        if action == "RENAME":
            new = _qualify(session, _named(rest.strip()))
            if not self._engine.has_schema(new[0], new[1]):
                raise errors.object_not_found(
                    f"Schema '{new[0]}.{new[1]}' does not exist or not authorized."
                )
            if sequences.get(new) is not None:
                raise _already_exists(new[2])
            sequences.rename(key, new)
            return _status(_SUCCESS, DDL)
        if action == "UNSET":
            if rest.strip().upper() != "COMMENT":
                raise errors.syntax_error("ALTER SEQUENCE ... UNSET takes COMMENT only.")
            sequence.comment = None
            return _status(_SUCCESS, DDL)
        rest = rest if action == "SET" else f"INCREMENT {rest}"
        changes = list(_SEQUENCE_SETTING.finditer(rest))
        if not changes or _SEQUENCE_SETTING.sub("", rest).strip():
            raise errors.syntax_error("ALTER SEQUENCE ... SET: unexpected syntax.")
        for change in changes:
            if change.group("step") is not None:
                if int(change.group("step")) == 0:
                    raise errors.syntax_error("A sequence's increment cannot be 0.")
                # The next value stays; the new step counts from it.
                sequence.increment = int(change.group("step"))
            elif change.group("comment") is not None:
                sequence.comment = change.group("comment").replace("''", "'")
            else:
                sequence.ordered = change.group("order").upper() == "ORDER"
        return _status(_SUCCESS, DDL)

    def _alter_session(self, session: Session, statement: exp.Alter) -> QueryResult:
        for action in statement.args.get("actions") or []:
            unset = bool(action.args.get("unset"))
            for item in action.expressions:
                if unset:
                    # UNSET puts the parameter back to its default.
                    name = item.this.name.upper()
                    if name in DEFAULT_PARAMETERS:
                        session.parameters[name] = DEFAULT_PARAMETERS[name]
                    else:
                        session.parameters.pop(name, None)
                    if name == "TIMEZONE":
                        session.cursor.execute("SET TimeZone = ?", [session.parameters[name]])
                    continue
                assignment = item.this
                name = assignment.this.name.upper()
                value = _literal_value(assignment.expression)
                if name == "TIMEZONE":
                    session.cursor.execute("SET TimeZone = ?", [value])
                session.parameters[name] = value
        return _status(_SUCCESS, ALTER_SESSION)

    def _transaction(self, session: Session, statement: exp.Expression) -> QueryResult:
        # COMMIT or ROLLBACK with nothing open, or BEGIN inside a transaction:
        # Snowflake accepts all three, DuckDB refuses them.
        begin = isinstance(statement, exp.Transaction)
        if begin != session.in_transaction:
            session.cursor.execute("BEGIN" if begin else translate.to_duckdb(statement))
            session.in_transaction = begin
        return _status(_SUCCESS, TRANSACTION)

    def _commit_before_ddl(self, session: Session) -> None:
        """DDL in Snowflake commits the open transaction and runs in one of its own."""
        if session.in_transaction:
            session.cursor.execute("COMMIT")
            session.in_transaction = False

    def _require_namespace(self, session: Session, statement: exp.Expression) -> None:
        if session.database is not None and session.schema is not None:
            return
        needs_database, needs_schema = translate.unqualified_relations(statement)
        action = _describe(statement)
        if needs_database and session.database is None:
            raise _no_current("database", action)
        if needs_schema and session.schema is None:
            raise _no_current("schema", action)


@dataclass
class _LoadPlan:
    """What a COPY INTO does with every file it loads."""

    target: exp.Table
    columns: list[str] | None  # those named after the table, if any
    described: list[list[Any]]  # the rows of DESCRIBE TABLE for the target
    file_format: dict[str, Any]
    query: exp.Select | None  # the transformation, if the COPY has one
    source: exp.Table  # the stage as the statement names it
    match: str  # MATCH_BY_COLUMN_NAME
    on_error: str
    params: list
    started: dt.datetime


def _is_scratch(table: exp.Table) -> bool:
    """A temporary table the emulator made itself: a result or the files of a stage."""
    return table.catalog == "temp" and table.db == "main" and table.name.startswith("sfemu_")


def _positions(statement: exp.Expression | None) -> int:
    """The highest ``$n`` a statement reads."""
    found = [0]
    for parameter in statement.find_all(exp.Parameter) if statement is not None else []:
        if isinstance(parameter.this, exp.Literal) and parameter.this.is_int:
            found.append(int(parameter.this.name))
    return max(found)


def _copy_options(statement: exp.Copy) -> dict[str, Any]:
    options: dict[str, Any] = {}
    for parameter in statement.args.get("params") or []:
        name = parameter.name.upper()
        if name == "FILE_FORMAT":
            options[name] = staging.property_values(parameter.expressions)
        elif name == "FILES":
            value = staging.property_values(
                [exp.Property(this=exp.var("FILES"), value=parameter.expression)]
            )["FILES"]
            options[name] = value if isinstance(value, list) else [value]
        else:
            options[name] = staging.property_values(
                [exp.Property(this=exp.var(name), value=parameter.expression)]
            )[name]
    return options


def _miscounted(plan: _LoadPlan, records: files.Records) -> Iterator[tuple[int, str]]:
    """The records of a CSV file that have another number of fields than the table has columns."""
    plain = plan.query is None and plan.match == "NONE" and not records.variant
    if not plain or not plan.file_format.get("ERROR_ON_COLUMN_COUNT_MISMATCH"):
        return
    expected = len(plan.columns or plan.described)
    for number, row in enumerate(records.rows, start=1):
        if len(row) != expected:
            yield (
                number,
                f"Number of columns in file ({len(row)}) does not match that of the "
                f"corresponding table ({expected}), use file format option "
                "error_on_column_count_mismatch=false to ignore this error",
            )


def _keys(records: files.Records) -> list[str]:
    """The keys of the objects of a semi-structured file, in the order first seen."""
    keys: dict[str, None] = {}
    for row in records.rows:
        value = json.loads(row[0]) if row and row[0] else None
        if isinstance(value, dict):
            keys.update(dict.fromkeys(value))
    return list(keys)


def _quoted(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _converted(value: str, kind: str, file_format: dict[str, Any], variant: bool) -> str:
    """Snowflake SQL that turns a field of a file into a value of a column's type."""
    base = kind.split("(")[0]
    if base in ("VARIANT", "ARRAY", "OBJECT"):
        if variant:
            return value
        return (
            f"PARSE_JSON({value})"
            if base != "VARIANT"
            else (f"COALESCE(TRY_PARSE_JSON({value}), TO_VARIANT({value}))")
        )
    if not variant:
        if base in ("VARCHAR", "TEXT", "STRING", "CHAR"):
            return value
        for prefix, option, function in (
            ("TIMESTAMP", "TIMESTAMP_FORMAT", f"TO_{base}"),
            ("DATE", "DATE_FORMAT", "TO_DATE"),
            ("TIME", "TIME_FORMAT", "TO_TIME"),
            ("BINARY", "BINARY_FORMAT", "TO_BINARY"),
        ):
            given = str(file_format.get(option) or "AUTO")
            if base.startswith(prefix) and (given.upper() != "AUTO" or prefix == "BINARY"):
                return f"{function}({value}, {_quoted(given)})"
            if base.startswith(prefix):
                break
    return f"CAST({value} AS {kind})"


_EXPLAIN_USING = re.compile(r"\s*USING\s+(TABULAR|JSON|TEXT)\b", re.IGNORECASE)
_ALTER_SEQUENCE = re.compile(
    r"\s*SEQUENCE\s+(?P<exists>IF\s+EXISTS\s+)?(?P<name>.+?)\s+"
    r"(?P<action>RENAME\s+TO|SET|UNSET|INCREMENT)\b(?P<rest>.*)$",
    re.IGNORECASE | re.DOTALL,
)
_SEQUENCE_SETTING = re.compile(
    r"\s*(?:INCREMENT\s+(?:BY\s+)?=?\s*(?P<step>-?\d+)"
    r"|COMMENT\s*=\s*'(?P<comment>(?:[^']|'')*)'"
    r"|(?P<order>NOORDER|ORDER)\b)",
    re.IGNORECASE,
)


def _named(text: str) -> exp.Table:
    """A name given as text, with Snowflake's casing applied."""
    try:
        table = exp.to_table(text, dialect=translate.SNOWFLAKE)
    except sqlglot.errors.ParseError as exc:
        raise errors.syntax_error(f"'{text}' is not a valid name.") from exc
    return translate.normalize(table)


def _next_value(sequence_id: str) -> exp.Expression:
    return exp.Anonymous(this=NEXTVAL, expressions=[exp.Literal.string(sequence_id)])


def _whole(node: exp.Expression | None, default: int) -> int:
    """An integer written in a statement, or the default if it is not there."""
    if node is None:
        return default
    try:
        return int(node.sql())
    except ValueError as exc:
        raise errors.syntax_error(f"'{node.sql()}' is not an integer.") from exc


# What the context functions answer about an account that is not there.
_ORGANIZATION = "SFEMU"
_REGION = "LOCAL"
_CLIENT = "sfemu"
_ADDRESS = "127.0.0.1"


def _resolve_context_functions(session: Session, statement: exp.Expression) -> None:
    """Replace CURRENT_DATABASE() and friends with this session's values."""
    values: dict[type[exp.Expression], Any] = {
        exp.CurrentDatabase: session.database,
        exp.CurrentSchema: session.schema,
        exp.CurrentWarehouse: session.warehouse,
        exp.CurrentRole: session.role,
        exp.CurrentUser: session.user,
        exp.CurrentAccount: session.account,
        exp.CurrentSession: str(session.id),
        exp.CurrentAccountName: session.account,
        exp.CurrentOrganizationName: _ORGANIZATION,
        exp.CurrentRegion: _REGION,
        exp.CurrentClient: _CLIENT,
        exp.CurrentIpAddress: _ADDRESS,
        exp.CurrentTransaction: None,
        exp.CurrentSchemas: json.dumps(
            [f"{session.database}.{session.schema}"] if session.schema else []
        ),
        exp.CurrentAvailableRoles: json.dumps([session.role] if session.role else []),
        exp.CurrentSecondaryRoles: json.dumps({"roles": "", "value": ""}),
    }
    for node in list(statement.find_all(*values)):
        value = values[type(node)]
        node.replace(exp.Null() if value is None else exp.Literal.string(value))


def _resolve_last_query_id(session: Session, statement: exp.Expression) -> None:
    """Replace LAST_QUERY_ID([n]) with the id of a statement this session ran.

    Counted from the end for a negative n (the default is -1, the latest) and
    from the session's first statement for a positive one; NULL if there is none.
    """
    for node in list(statement.find_all(exp.Anonymous)):
        if node.name.upper() != "LAST_QUERY_ID":
            continue
        position = -1
        if node.expressions:
            try:
                position = int(node.expressions[0].sql())
            except ValueError:
                raise errors.unsupported("LAST_QUERY_ID of anything but a number") from None
        ids = session.query_ids
        index = position - 1 if position > 0 else position
        known = position != 0 and -len(ids) <= index < len(ids)
        node.replace(exp.Literal.string(ids[index]) if known else exp.Null())


# The result types a column of a kind kept by the engine comes out of DuckDB as.
_HELD_AS = {held.lower() for held in semi.RECORDED.values()}

_DUCKDB_TYPES = {
    "real": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "time": "TIME",
    "timestamp_ntz": "TIMESTAMP",
    "timestamp_ltz": "TIMESTAMPTZ",
    "timestamp_tz": "TIMESTAMPTZ",
    "binary": "BLOB",
}


def _duckdb_type(column: Column) -> str:
    """The DuckDB type for a result column that was built here, not by DuckDB."""
    if column.type == "fixed":
        return f"DECIMAL({column.precision or 38}, {column.scale or 0})"
    return _DUCKDB_TYPES.get(column.type, "VARCHAR")


def _arrow_table(rows: list[Any], width: int) -> pa.Table | None:
    """Rows of Python values as an Arrow table, if Arrow can tell their types."""
    try:
        return pa.table({f"c{i}": pa.array([row[i] for row in rows]) for i in range(width)})
    except (pa.ArrowException, TypeError, ValueError, OverflowError):
        return None


_DATE_PARAMETERS = (
    "DATE_INPUT_FORMAT",
    "TIME_INPUT_FORMAT",
    "TIMESTAMP_INPUT_FORMAT",
    "WEEK_START",
    "WEEK_OF_YEAR_POLICY",
)


def _output_formats(session: Session) -> dict[str, str]:
    """How the session prints and reads dates and times.

    Its *_OUTPUT_FORMAT parameters by the kind they print, and its input
    formats and week settings by their own names.
    """
    parameters = session.parameters
    general = str(parameters.get("TIMESTAMP_OUTPUT_FORMAT") or "")
    found = {
        semi.DATE: parameters.get("DATE_OUTPUT_FORMAT"),
        semi.TIME: parameters.get("TIME_OUTPUT_FORMAT"),
        semi.TIMESTAMP: parameters.get("TIMESTAMP_NTZ_OUTPUT_FORMAT") or general,
        semi.TIMESTAMP_LTZ: parameters.get("TIMESTAMP_LTZ_OUTPUT_FORMAT") or general,
        semi.TIMESTAMP_TZ: parameters.get("TIMESTAMP_TZ_OUTPUT_FORMAT") or general,
    }
    # What else of the session the rewriter of dates goes by, under its own name.
    for name in _DATE_PARAMETERS:
        found[name] = parameters.get(name)
    return {kind: str(pattern) for kind, pattern in found.items() if pattern}


def _column_kind(data_type: str) -> str:
    """The kind, as sfemu.sql.semi understands it, of a DuckDB column type."""
    if data_type == "JSON":
        return semi.VARIANT
    if data_type.startswith("DECIMAL") or data_type.endswith("INT"):
        return semi.NUMBER
    if data_type in ("DOUBLE", "FLOAT"):
        return semi.NUMBER
    if data_type == "VARCHAR":
        return semi.TEXT
    if data_type == "BOOLEAN":
        return semi.BOOLEAN
    if data_type == "DATE":
        return semi.DATE
    if data_type == "TIMESTAMP WITH TIME ZONE":
        return semi.TIMESTAMP_LTZ
    if data_type.startswith("TIMESTAMP"):
        return semi.TIMESTAMP
    if data_type.startswith("TIME"):
        return semi.TIME
    return "OTHER"


def _schema_target(session: Session, target: exp.Table, action: str) -> tuple[str, str]:
    """Resolve the (database, schema) a CREATE or DROP SCHEMA names, and pin it in the AST."""
    # sqlglot parses a schema name as a table reference with no table part.
    database = target.catalog or session.database
    if database is None:
        raise _no_current("database", action)
    target.set("catalog", exp.to_identifier(database, quoted=True))
    return database, target.db


def _qualify(session: Session, table: exp.Table) -> tuple[str, str, str]:
    return table.catalog or session.database, table.db or session.schema, table.name


def _describe(statement: exp.Expression) -> str:
    kind = statement.args.get("kind")
    head = statement.key.upper()
    if isinstance(statement, exp.Command):
        return str(statement.this).upper()
    return f"{head} {kind}" if isinstance(kind, str) else head


def _literal_value(node: exp.Expression) -> Any:
    if isinstance(node, exp.Boolean):
        return bool(node.this)
    if isinstance(node, exp.Literal) and not node.is_string:
        return int(node.this) if node.is_int else float(node.this)
    return node.name


def _bind_rows(bindings: Any) -> list[list] | None:
    """The rows of an array bind, or None when the binds are plain scalars.

    An array bind carries a list of values per bind, one entry per row.
    """
    if not isinstance(bindings, dict) or not any(
        isinstance(b, dict) and isinstance(b.get("value"), list) for b in bindings.values()
    ):
        return None
    columns = []
    for position in _bind_positions(bindings):
        binding = bindings[position]
        if not isinstance(binding, dict) or not isinstance(binding.get("value"), list):
            raise errors.bad_request("array binds must be arrays for every bind")
        kind = str(binding.get("type", "ANY")).upper()
        columns.append([_bind_value(kind, value) for value in binding["value"]])
    if len({len(column) for column in columns}) != 1:
        raise errors.bad_request("array binds must all have the same length")
    return [list(row) for row in zip(*columns, strict=True)]


def _bind_positions(bindings: dict[str, Any]) -> list[str]:
    try:
        return sorted(bindings, key=int)
    except ValueError as exc:
        raise errors.bad_request("binding positions must be numbers") from exc


def _bind_values(bindings: dict[str, Any] | None) -> list:
    """Turn the driver's positional (qmark) bindings into DuckDB parameters."""
    if not bindings:
        return []
    if not isinstance(bindings, dict):
        raise errors.bad_request("bindings must be an object")
    values = []
    for position in _bind_positions(bindings):
        binding = bindings[position]
        if not isinstance(binding, dict):
            raise errors.bad_request(f"binding {position} must be an object")
        kind = str(binding.get("type", "ANY")).upper()
        values.append(_bind_value(kind, binding.get("value")))
    return values


_EPOCH = dt.datetime(1970, 1, 1)
_NOT_RECOGNIZED = {
    "BOOLEAN": "Boolean",
    "DATE": "Date",
    "TIME": "Time",
    "BINARY": "Binary",
    "TIMESTAMP_NTZ": "Timestamp",
    "TIMESTAMP_LTZ": "Timestamp",
    "TIMESTAMP_TZ": "Timestamp",
}


def _bind_value(kind: str, value: Any) -> Any:
    """One bind value, sent as a string in Snowflake's wire encoding, as a Python value."""
    if value is None:
        return None
    if isinstance(value, list):
        raise errors.bad_request("a bind value cannot be a nested array")
    if kind in ("TEXT", "ANY"):
        return value
    if kind not in ("FIXED", "REAL", *_NOT_RECOGNIZED):
        raise errors.unsupported(f"bind type {kind}")
    try:
        return _bind_scalar(kind, str(value))
    except (ValueError, ArithmeticError) as exc:
        what = _NOT_RECOGNIZED.get(kind, "Numeric")
        raise SnowflakeError(
            "100038", "22018", f"{what} value '{value}' is not recognized"
        ) from exc


def _bind_scalar(kind: str, value: str) -> Any:
    if kind == "FIXED":
        return int(value) if value.lstrip("-").isdigit() else Decimal(value)
    if kind == "REAL":
        return float(value)
    if kind == "BOOLEAN":
        if value.lower() not in ("true", "false"):
            raise ValueError(value)
        return value.lower() == "true"
    if kind == "BINARY":
        return bytes.fromhex(value)
    if kind == "DATE":  # milliseconds since the epoch
        return (_EPOCH + dt.timedelta(milliseconds=int(value))).date()
    if kind == "TIME":  # nanoseconds since midnight
        return (_EPOCH + dt.timedelta(microseconds=int(value) // 1000)).time()
    # Timestamps: nanoseconds since the epoch, in UTC. TIMESTAMP_TZ may add
    # the zone as " <offset in minutes + 1440>".
    nanos, _, zone = value.partition(" ")
    moment = _EPOCH + dt.timedelta(microseconds=int(nanos) // 1000)
    if kind == "TIMESTAMP_NTZ":
        return moment
    moment = moment.replace(tzinfo=dt.UTC)
    if zone:
        moment = moment.astimezone(dt.timezone(dt.timedelta(minutes=int(zone) - 1440)))
    return moment


def _already_exists(name: str) -> SnowflakeError:
    return SnowflakeError(
        "002002", "42710", f"SQL compilation error:\nObject '{name}' already exists."
    )


def _cannot_use() -> SnowflakeError:
    return SnowflakeError(
        "002043",
        "02000",
        "SQL compilation error:\nObject does not exist, or operation cannot be performed.",
    )


def _no_current(what: str, action: str) -> SnowflakeError:
    code = "090105" if what == "database" else "090106"
    return SnowflakeError(
        code,
        "22000",
        f"Cannot perform {action}. This session does not have a current {what}. "
        f"Call 'USE {what.upper()}', or use a qualified name.",
    )


def _statement_count(session: Session) -> int:
    """How many statements one request may hold; Snowflake's default is 1, and 0 is any."""
    try:
        return max(0, int(session.parameters.get("MULTI_STATEMENT_COUNT", 1)))
    except (TypeError, ValueError):
        return 1


def _result_format(session: Session) -> str:
    """The result format the driver asked for at login, if we speak it."""
    for name in ("QUERY_RESULT_FORMAT", "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT"):
        value = session.parameters.get(name)
        if isinstance(value, str) and value.lower() == ARROW:
            return ARROW
    return JSON


def _chunk_rows(session: Session) -> int:
    """Rows per result chunk; Snowflake's default is 160."""
    try:
        size = int(session.parameters.get("CLIENT_RESULT_CHUNK_SIZE", 160))
    except (TypeError, ValueError):
        return 160
    return max(1, min(65_536, size))
