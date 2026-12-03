"""Scalar, aggregate and table functions of Snowflake that DuckDB lacks or names otherwise.

What is here needs no knowledge of the types of its arguments, unlike the
rules of :mod:`sfemu.sql.semi` and :mod:`sfemu.sql.dates`: each function is
replaced by an expression or by a macro of ``memory.main`` that does the same.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import duckdb
import sqlglot
from sqlglot import exp

from sfemu import errors
from sfemu.variant import SCHEMA

# Functions sqlglot has no model for that are answered here.
_TABLE_FUNCTIONS: dict[type[exp.Expression], str] = {
    exp.SplitToTable: "sf_split_to_table",
    exp.StrtokSplitToTable: "sf_strtok_split_to_table",
}
_WINDOWED = {"RATIO_TO_REPORT", "CONDITIONAL_TRUE_EVENT"}
FUNCTIONS = frozenset({"HASH", "HAVERSINE", *_WINDOWED})
TABLE_FUNCTIONS = tuple(_TABLE_FUNCTIONS)

# Radius of the Earth Snowflake's HAVERSINE goes by, in kilometres.
_EARTH = 6371
_SPLIT_COLUMNS = (
    'SELECT 1 AS "SEQ", unnest(range(1, len(parts) + 1)) AS "INDEX", unnest(parts) AS "VALUE"'
)

_MACROS = [
    # True for TRUE and for a number that rounds to anything but zero.
    ("sf_truth", "x", "round(CAST(x AS DOUBLE)) <> 0"),
    # DuckDB's hash is unsigned; Snowflake's is a signed 64-bit number. The
    # values differ from Snowflake's, as they do between its own versions.
    ("sf_getbit", "x, place", "(CAST(x AS BIGINT) >> CAST(place AS BIGINT)) & 1"),
    ("sf_hash", "h", "CAST(CAST(h AS HUGEINT) - 9223372036854775808 AS DECIMAL(19, 0))"),
    (
        "sf_width_bucket",
        "v, low, high, buckets",
        "CASE WHEN v < low THEN 0 WHEN v >= high THEN buckets + 1 "
        "ELSE CAST(floor((v - low) * buckets / (high - low)) AS BIGINT) + 1 END",
    ),
    (
        "sf_haversine",
        "lat1, lon1, lat2, lon2",
        f"2 * {_EARTH} * asin(sqrt(pow(sin(radians(lat2 - lat1) / 2), 2) + "
        "cos(radians(lat1)) * cos(radians(lat2)) * pow(sin(radians(lon2 - lon1) / 2), 2)))",
    ),
]
_TABLE_MACROS = [
    (
        "sf_split_to_table",
        "s, d",
        f"{_SPLIT_COLUMNS} FROM (SELECT string_split(s, d) AS parts)",
    ),
    # Every character of the second argument separates; empty pieces are dropped.
    (
        "sf_strtok_split_to_table",
        "s, d",
        f"{_SPLIT_COLUMNS} FROM (SELECT list_filter("
        "string_split_regex(s, '[' || regexp_escape(d) || ']'), lambda x: x <> '') AS parts)",
    ),
]


def install(connection: duckdb.DuckDBPyConnection) -> None:
    for name, parameters, body in _MACROS:
        connection.execute(f"CREATE OR REPLACE MACRO {SCHEMA}.{name}({parameters}) AS {body}")
    for name, parameters, body in _TABLE_MACROS:
        connection.execute(f"CREATE OR REPLACE MACRO {SCHEMA}.{name}({parameters}) AS TABLE {body}")


def _call(name: str, *arguments: exp.Expression) -> exp.Expression:
    return exp.Anonymous(this=f"{SCHEMA}.{name}", expressions=list(arguments))


def drop_dual(statement: exp.Expression) -> None:
    """``SELECT ... FROM DUAL`` is a SELECT with no FROM: Oracle's table of one row."""
    for select in statement.find_all(exp.Select):
        source = select.args.get("from_")
        table = source.this if source is not None else None
        if (
            isinstance(table, exp.Table)
            and isinstance(table.this, exp.Identifier)
            and table.name.upper() == "DUAL"
            and not table.db
            and not select.args.get("joins")
        ):
            select.set("from_", None)


def rewrite(statement: exp.Expression) -> None:
    """Replace, in place, the functions this module answers."""
    nodes = list(statement.walk(bfs=False))
    # Children before their parents: 2147483647 + 1 - 1 folds from the inside.
    for node in reversed(nodes):
        rule = _RULES.get(type(node))
        if rule is not None:
            rule(node)


def _truth(value: exp.Expression) -> exp.Expression:
    return _call("sf_truth", value)


def _boolnot(node: exp.Expression) -> None:
    node.replace(exp.Not(this=_truth(node.this)))


def _logical(operator: type[exp.Expression]) -> Callable[[exp.Expression], None]:
    def rule(node: exp.Expression) -> None:
        left, right = _truth(node.this), _truth(node.expression)
        node.replace(exp.Paren(this=operator(this=left, expression=right)))

    return rule


def _width_bucket(node: exp.WidthBucket) -> None:
    arguments = [
        node.this,
        node.args["min_value"],
        node.args["max_value"],
        node.args["num_buckets"],
    ]
    node.replace(_call("sf_width_bucket", *arguments))


def _byte_length(node: exp.Expression) -> None:
    node.replace(exp.Anonymous(this="STRLEN", expressions=[exp.cast(node.this, "VARCHAR")]))


def _median(node: exp.Median) -> None:
    """The middle of whole numbers may fall between two: DuckDB would round it."""
    node.set("this", exp.cast(node.this.pop(), "DOUBLE"))


def _percentile_cont(node: exp.PercentileCont) -> None:
    order = node.parent.expression if isinstance(node.parent, exp.WithinGroup) else None
    if isinstance(order, exp.Order) and order.expressions:
        ordered = order.expressions[0]
        ordered.set("this", exp.cast(ordered.this.pop(), "DOUBLE"))


def _getbit(node: exp.Getbit) -> None:
    node.replace(_call("sf_getbit", node.this, node.expression))


def _hll(node: exp.Expression) -> None:
    node.replace(exp.ApproxDistinct(this=node.this))


def _listagg(node: exp.GroupConcat) -> None:
    """LISTAGG of no rows, or of NULLs only, is an empty string and not NULL."""
    whole = node.parent if isinstance(node.parent, exp.Window) else node
    parent, key, index = whole.parent, whole.arg_key, whole.index
    wrapped = exp.Coalesce(this=whole, expressions=[exp.Literal.string("")])
    if parent is not None:
        parent.set(key, wrapped, index=index)


def _anonymous(node: exp.Anonymous) -> None:
    name = node.name.upper()
    arguments = node.expressions
    if name == "HASH":
        node.replace(_call("sf_hash", exp.Anonymous(this="HASH", expressions=arguments)))
    elif name == "HAVERSINE":
        if len(arguments) != 4:
            raise errors.syntax_error("HAVERSINE takes two latitudes and two longitudes.")
        node.replace(_call("sf_haversine", *arguments))
    elif name in _WINDOWED:
        _windowed(node, name)


def _windowed(node: exp.Anonymous, name: str) -> None:
    window = node.parent
    if not isinstance(window, exp.Window) or len(node.expressions) != 1:
        raise errors.syntax_error(f"{name} takes one argument and an OVER clause.")
    value = node.expressions[0]
    if name == "RATIO_TO_REPORT":
        node.replace(exp.Sum(this=value.copy()))
        # The window is moved into the division, whose place is noted first.
        parent, key, index = window.parent, window.arg_key, window.index
        ratio = exp.Div(this=exp.cast(value, "DOUBLE"), expression=window)
        parent.set(key, exp.Paren(this=ratio), index=index)
    else:
        # The number of rows so far, in the order of the window, the condition held for.
        flag = exp.Case(ifs=[exp.If(this=value, true=exp.Literal.number(1))]).else_("0")
        node.replace(exp.Sum(this=flag))


def _table_function(node: exp.Expression) -> None:
    holder = node.parent
    if (
        not isinstance(holder, exp.Lateral | exp.TableFromRows | exp.Table)
        or holder.this is not node
    ):
        return
    if node.expression is None:
        raise errors.syntax_error(f"{node.sql_name()} takes a string and a delimiter.")
    parent, key, index = holder.parent, holder.arg_key, holder.index
    table = exp.Table(this=_call(_TABLE_FUNCTIONS[type(node)], node.this, node.expression))
    alias = holder.args.get("alias")
    if alias is not None and alias.this is not None:
        table.set("alias", exp.TableAlias(this=alias.this))
    parent.set(key, table, index=index)


# Where a function takes a whole number: the arguments, by function. A NUMBER
# column is a DECIMAL(38, 0) to DuckDB, which wants an integer type there.
_WHOLE: dict[type[exp.Expression], tuple[str, ...]] = {
    exp.BitwiseAnd: ("this", "expression"),
    exp.BitwiseOr: ("this", "expression"),
    exp.BitwiseXor: ("this", "expression"),
    exp.BitwiseNot: ("this",),
    exp.BitwiseAndAgg: ("this",),
    exp.BitwiseOrAgg: ("this",),
    exp.BitwiseXorAgg: ("this",),
    exp.Factorial: ("this",),
    exp.Chr: ("expressions",),
    exp.Repeat: ("times",),
    exp.Pad: ("expression",),
    exp.Left: ("expression",),
    exp.Right: ("expression",),
    exp.Substring: ("start", "length"),
    exp.SplitPart: ("part_index",),
    exp.Strtok: ("part_index",),
    exp.Stuff: ("start", "length"),
    exp.RegexpExtract: ("position", "occurrence", "group"),
    exp.RegexpInstr: ("position", "occurrence", "option", "group"),
    exp.RegexpCount: ("position",),
    exp.RegexpReplace: ("position", "occurrence"),
    exp.StrPosition: ("position",),
    exp.TimestampFromParts: ("year", "month", "day", "hour", "min", "sec", "nano"),
    exp.Ntile: ("this",),
    exp.Lag: ("offset",),
    exp.Lead: ("offset",),
    exp.NthValue: ("offset",),
    exp.Randstr: ("this",),
    exp.Space: ("this",),
    exp.ArraySlice: ("start", "end"),
}
# DuckDB takes no wider integer for these.
_NARROW = (exp.Chr, exp.Factorial, exp.Pad)
RAW = "sfemu_raw"


def whole(value: exp.Expression, to: str = "BIGINT") -> exp.Expression:
    """A value as the integer DuckDB wants; one written as a whole number is left alone.

    The type is marked so that the translation leaves it be: an integer type
    in a statement is Snowflake's, a NUMBER(38, 0).
    """
    if _whole(value) is not None or value.is_string or isinstance(value, exp.Null):
        return value
    if isinstance(value, exp.Cast) and value.to.meta.get(RAW):
        return value
    data_type = exp.DataType.build(to, dialect="duckdb")
    data_type.meta[RAW] = True
    return exp.Cast(this=value, to=data_type)


def coerce(statement: exp.Expression) -> None:
    """Give the functions that take a whole number an integer where they have a NUMBER."""
    for node in list(statement.walk()):
        keys = _WHOLE.get(type(node))
        if keys is None:
            continue
        to = "INTEGER" if isinstance(node, _NARROW) else "BIGINT"
        for key in keys:
            value = node.args.get(key)
            if isinstance(value, list):
                node.set(key, [whole(item.pop(), to) for item in list(value)])
            elif value is not None:
                node.set(key, whole(value.pop(), to))


def _as_snowflake(template: str, *arguments: exp.Expression) -> exp.Expression:
    """Snowflake SQL with ``A0``, ``A1``... standing for the arguments.

    What comes out is still Snowflake's: the rewrites that follow this one
    translate it as if it had been written so.
    """
    tree = sqlglot.parse_one(template, dialect="snowflake")
    for column in list(tree.find_all(exp.Column)):
        name = column.name
        if name[:1] == "A" and name[1:].isdigit():
            column.replace(arguments[int(name[1:])])
    return tree


def _map(template: str, *keys: str) -> Callable[[exp.Expression], None]:
    """A MAP function as the OBJECT function that does the same.

    A MAP is kept as an OBJECT is, a JSON object, so one answers for the other.
    """

    def rule(node: exp.Expression) -> None:
        arguments = [node.args[key] for key in keys]
        node.replace(_as_snowflake(template, *arguments))

    return rule


def _map_edit(name: str) -> Callable[[exp.Expression], None]:
    def rule(node: exp.Expression) -> None:
        arguments = [node.this, *node.expressions]
        for key in ("key", "value", "update_flag"):
            if node.args.get(key) is not None:
                arguments.append(node.args[key])
        names = ", ".join(f"A{index}" for index in range(len(arguments)))
        node.replace(_as_snowflake(f"{name}({names})", *arguments))

    return rule


def _whole(node: exp.Expression) -> int | None:
    """The value of an integer literal, signed or in parentheses; None for anything else."""
    if isinstance(node, exp.Paren):
        return _whole(node.this)
    if isinstance(node, exp.Neg):
        value = _whole(node.this)
        return None if value is None else -value
    if isinstance(node, exp.Literal) and not node.is_string and node.name.isdigit():
        return int(node.name)
    return None


_FOLDS: dict[type[exp.Expression], Callable[[int, int], int]] = {
    exp.Add: lambda a, b: a + b,
    exp.Sub: lambda a, b: a - b,
    exp.Mul: lambda a, b: a * b,
}


def _fold(node: exp.Expression) -> None:
    """Arithmetic of whole numbers written out is done here.

    A number is a NUMBER(38, 0) to Snowflake. To DuckDB a literal is of the
    smallest integer type that holds it, and 2147483647 + 1 overflows.
    """
    left, right = _whole(node.this), _whole(node.expression)
    if left is None or right is None:
        return
    value = _FOLDS[type(node)](left, right)
    literal: exp.Expression = exp.Literal.number(abs(value))
    node.replace(exp.Paren(this=exp.Neg(this=literal)) if value < 0 else literal)


_RULES: dict[type[exp.Expression], Callable[[Any], None]] = {
    exp.Boolnot: _boolnot,
    exp.Booland: _logical(exp.And),
    exp.Boolor: _logical(exp.Or),
    exp.Xor: _logical(exp.NEQ),
    exp.WidthBucket: _width_bucket,
    exp.ByteLength: _byte_length,
    exp.Hll: _hll,
    exp.Getbit: _getbit,
    exp.Median: _median,
    exp.PercentileCont: _percentile_cont,
    exp.GroupConcat: _listagg,
    exp.Anonymous: _anonymous,
    exp.Add: _fold,
    exp.Sub: _fold,
    exp.Mul: _fold,
    **dict.fromkeys(_TABLE_FUNCTIONS, _table_function),
    exp.MapKeys: _map("OBJECT_KEYS(A0)", "this"),
    exp.MapSize: _map("ARRAY_SIZE(OBJECT_KEYS(A0))", "this"),
    # sqlglot calls the map, which is the second argument, the key.
    exp.MapContainsKey: _map("ARRAY_CONTAINS(A0::VARIANT, OBJECT_KEYS(A1))", "this", "key"),
    exp.MapCat: _map(
        "PARSE_JSON(JSON_MERGE_PATCH(TO_JSON(A0), TO_JSON(A1)))::OBJECT", "this", "expression"
    ),
    exp.MapInsert: _map_edit("OBJECT_INSERT"),
    exp.MapDelete: _map_edit("OBJECT_DELETE"),
    exp.MapPick: _map_edit("OBJECT_PICK"),
}
