"""Snowflake SQL in, DuckDB SQL out, by way of sqlglot."""

from __future__ import annotations

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from sfemu import errors
from sfemu.sql import dates, functions, positional, semi

SNOWFLAKE = "snowflake"
DUCKDB = "duckdb"


def parse(sql: str) -> list[exp.Expression]:
    """Parse Snowflake SQL into statements with Snowflake identifier casing applied."""
    put = _PUT.match(sql)
    if put is not None:
        return [_put(put)]
    try:
        statements = sqlglot.parse(sql, read=SNOWFLAKE)
    except (ParseError, TokenError) as exc:
        # TokenError is the tokenizer's failure, e.g. an unterminated string.
        raise errors.syntax_error(_plain(str(exc))) from exc
    statements = [s for s in statements if s is not None]
    for statement in statements:
        # Keys of an object literal ({'a': 1}) are strings, not identifiers,
        # so they must keep their case.
        for pair in statement.find_all(exp.PropertyEQ):
            if isinstance(pair.this, exp.Identifier):
                pair.this.set("quoted", True)
    # Unquoted identifiers fold to upper case in Snowflake; do it once, here.
    statements = [normalize_identifiers(s, dialect=SNOWFLAKE) for s in statements]
    return statements


# PUT is read here and not by sqlglot, whose tokenizer takes the "/*" of
# file:///tmp/*.csv for the start of a comment.
_PUT = re.compile(
    r"\s*PUT\s+(?:/\*.*?\*/\s*)?(?P<source>'file://[^']*'|file://\S+)\s+"
    r"(?P<target>'@[^']*'|@[^\s;]+|\?)"
    r"(?P<options>(?:\s+\w+\s*=\s*\w+)*)\s*;?\s*$",
    re.IGNORECASE | re.DOTALL,
)
_PUT_OPTION = re.compile(r"(\w+)\s*=\s*(\w+)")


def _put(found: re.Match[str]) -> exp.Put:
    options = []
    target = found.group("target")
    for name, value in _PUT_OPTION.findall(found.group("options")):
        given: exp.Expression = exp.var(value)
        if value.upper() in ("TRUE", "FALSE"):
            given = exp.Boolean(this=value.upper() == "TRUE")
        options.append(exp.Property(this=exp.var(name), value=given))
    return exp.Put(
        this=exp.Literal.string(found.group("source").strip("'")),
        target=exp.Placeholder() if target == "?" else exp.var(target.strip("'")),
        properties=exp.Properties(expressions=options),
    )


def normalize(expression: exp.Expression) -> exp.Expression:
    """Apply Snowflake's identifier casing to a name parsed on its own."""
    return normalize_identifiers(expression, dialect=SNOWFLAKE)


def tokens(sql: str) -> list[tuple[str, str]]:
    """(token type, text) pairs of a statement sqlglot could only keep as raw text."""
    try:
        return [(t.token_type.name, t.text) for t in sqlglot.tokenize(sql, read=SNOWFLAKE)]
    except TokenError as exc:
        raise errors.syntax_error(_plain(str(exc))) from exc


# Snowflake's INT, BIGINT, SMALLINT, TINYINT and BYTEINT are all synonyms of
# NUMBER(38, 0); in DuckDB they would be 32-, 64-, 16- and 8-bit integers.
_INTEGER_TYPES = {
    exp.DataType.Type.INT,
    exp.DataType.Type.BIGINT,
    exp.DataType.Type.SMALLINT,
    exp.DataType.Type.TINYINT,
    exp.DataType.Type.MEDIUMINT,
}


_SEMI_STRUCTURED_TYPES = {
    exp.DataType.Type.VARIANT,
    exp.DataType.Type.OBJECT,
    exp.DataType.Type.ARRAY,
    exp.DataType.Type.MAP,
}


def to_duckdb(statement: exp.Expression, lookup: semi.Lookup | None = None) -> str:
    return compile(statement, lookup)[0]


def compile(
    statement: exp.Expression,
    lookup: semi.Lookup | None = None,
    formats: dict[str, str] | None = None,
) -> tuple[str, list[str | None] | None]:
    """DuckDB SQL for a statement, and the kinds of its result columns where known.

    ``lookup`` tells the kinds of a table's columns and ``formats`` how the
    session prints dates and times; see :mod:`sfemu.sql.semi`.
    """
    statement = statement.copy()  # keep Snowflake's types in the caller's tree
    positional.rewrite(statement, lookup)
    functions.rewrite(statement)
    kinds = semi.rewrite(statement, lookup, formats)
    functions.coerce(statement)
    for data_type in list(statement.find_all(exp.DataType)):
        if data_type.meta.get(functions.RAW):
            continue  # the emulator's own, and meant as written
        if data_type.this in _INTEGER_TYPES:
            data_type.replace(exp.DataType.build("DECIMAL(38, 0)"))
        elif data_type.this in _SEMI_STRUCTURED_TYPES:
            # VARIANT, OBJECT and ARRAY are all kept as JSON: see sfemu.variant.
            data_type.replace(exp.DataType.build("JSON", dialect=DUCKDB))
    for merge in statement.find_all(exp.Merge):
        # DuckDB takes bare column names as the targets of UPDATE SET.
        for update in merge.find_all(exp.Update):
            for assignment in update.expressions:
                if isinstance(assignment.this, exp.Column):
                    assignment.this.replace(exp.column(assignment.this.this.copy()))
    for properties in statement.find_all(exp.Properties):
        # Dropped silently by the generator otherwise, with a warning per statement.
        for prop in list(properties.expressions):
            if isinstance(prop, exp.TransientProperty | exp.CopyGrantsProperty):
                prop.pop()
    # Every identifier is quoted so DuckDB stores the case Snowflake would.
    return statement.sql(dialect=DUCKDB, identify=True), kinds


def output_kinds(
    query: exp.Expression, names: list[str], lookup: semi.Lookup | None = None
) -> dict[str, str | None]:
    """The kinds of the named result columns of a query: see :mod:`sfemu.sql.semi`."""
    query = query.copy()
    positional.rewrite(query, lookup)
    return semi.output_kinds(query, names, lookup)


def bind_count(statement: exp.Expression) -> int:
    return sum(1 for _ in statement.find_all(exp.Placeholder))


def relations(statement: exp.Expression) -> list[exp.Table]:
    """The tables and views a statement refers to by name, CTE references excluded."""
    cte_names = {cte.alias for cte in statement.find_all(exp.CTE)}
    return [
        table
        for table in statement.find_all(exp.Table)
        if isinstance(table.this, exp.Identifier)
        and (table.db or table.name not in cte_names)
        and table.db != "INFORMATION_SCHEMA"  # answered by sfemu.sql.metadata
    ]


# Functions sqlglot has no model for that the rewrites answer.
_ANSWERED = semi.FUNCTIONS | dates.FUNCTIONS | functions.FUNCTIONS


def check_supported(statement: exp.Expression) -> None:
    """Reject what would run on DuckDB but is not Snowflake.

    The statement types are filtered by the executor; this covers what hides
    inside an accepted statement.
    """
    scans = {id(scan) for scan in result_scans(statement)}
    for node in statement.walk():
        if id(node) in scans or id(node.parent) in scans and node is node.parent.this:
            continue  # the executor answers RESULT_SCAN itself
        if isinstance(node, exp.Anonymous) and node.name.upper() in _ANSWERED:
            continue
        if isinstance(node, exp.Table) and isinstance(node.this, exp.Explode):
            continue  # FLATTEN without TABLE( ) around it
        if isinstance(node, exp.Anonymous):
            # A function sqlglot has no Snowflake model for goes to DuckDB by
            # name: at best a DuckDB function (list_value), at worst a
            # same-named one with other semantics.
            raise errors.unsupported(f"function {node.name.upper()}")
        if isinstance(node, exp.Table) and isinstance(node.this, functions.TABLE_FUNCTIONS):
            continue
        if is_stage(node) or infer_schema(node) is not None:
            continue  # read by the executor: see sfemu.sql.staging
        if isinstance(node.parent, exp.TableFromRows) and infer_schema(node.parent) is not None:
            continue
        if isinstance(node, exp.Table) and not isinstance(node.this, exp.Identifier):
            raise errors.unsupported(f"table function {_callable_name(node.this)}")
        if isinstance(node, exp.Unnest | exp.ReadCSV):
            raise errors.unsupported(f"table function {_callable_name(node)}")


def is_stage(node: exp.Expression) -> bool:
    """Whether a FROM item is a stage location: ``@stage/path``."""
    return (
        isinstance(node, exp.Table)
        and isinstance(node.this, exp.Var | exp.Literal)
        and node.name.startswith("@")
    )


def infer_schema(node: exp.Expression) -> exp.Anonymous | None:
    """The call inside ``TABLE(INFER_SCHEMA(...))``, if that is what a FROM item is."""
    call = node.this if isinstance(node, exp.TableFromRows) else None
    if isinstance(call, exp.Anonymous) and call.name.upper() == "INFER_SCHEMA":
        return call
    return None


def result_scans(statement: exp.Expression) -> list[exp.Expression]:
    """The FROM items that are RESULT_SCAN(...), with or without TABLE( ) around."""
    return [
        node
        for node in statement.find_all(exp.TableFromRows, exp.Table)
        if isinstance(node.this, exp.Anonymous) and node.this.name.upper() == "RESULT_SCAN"
    ]


def _callable_name(node: exp.Expression) -> str:
    if isinstance(node, exp.Anonymous):
        return node.name.upper()
    if isinstance(node, exp.Func):
        return node.sql_name()
    return node.key.upper()


def name_projections(statement: exp.Expression) -> None:
    """Give unaliased expressions the column name Snowflake would derive.

    Snowflake names such a column after its SQL text, upper-cased. We derive it
    from sqlglot's rendering, so spacing can differ from the text as typed.
    """
    select = statement
    while isinstance(select, exp.SetOperation):
        select = select.left
    if not isinstance(select, exp.Select):
        return
    for projection in list(select.expressions):
        positional = isinstance(projection, exp.Column) and isinstance(
            projection.this, exp.Parameter
        )
        if not positional and (
            isinstance(projection, exp.Alias | exp.Column | exp.Star) or projection.is_star
        ):
            continue
        # t.$2 is named $2: the column it stands for is only found out later.
        name = (projection.this if positional else projection).sql(dialect=SNOWFLAKE).upper()
        projection.replace(exp.alias_(projection.copy(), exp.to_identifier(name, quoted=True)))


def unqualified_relations(statement: exp.Expression) -> tuple[bool, bool]:
    """Whether any relation relies on the current (database, schema) to resolve."""
    needs_database = needs_schema = False
    for table in relations(statement):
        needs_database = needs_database or not table.catalog
        needs_schema = needs_schema or not table.db
    return needs_database, needs_schema


def _plain(message: str) -> str:
    # sqlglot underlines the offending token with ANSI escapes.
    return message.replace("\x1b[4m", "").replace("\x1b[0m", "")
