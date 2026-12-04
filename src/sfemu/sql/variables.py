"""Session variables: ``SET``, ``UNSET``, ``$name`` and ``IDENTIFIER(...)``.

A variable holds one value and the DuckDB type it had when it was set. Wherever
a statement says ``$name`` the value is written in its place as a literal,
before anything else looks at the statement, so a variable is good wherever a
literal is.
"""

from __future__ import annotations

import datetime as dt
import decimal
import re
from dataclasses import dataclass
from typing import Any

from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from sfemu import errors

_SNOWFLAKE = "snowflake"

# Snowflake's names for the DuckDB types a value read back from DuckDB can have.
_TEMPORAL = {
    "DATE": "DATE",
    "TIME": "TIME",
    "TIMESTAMP": "TIMESTAMP_NTZ",
    "TIMESTAMP_NS": "TIMESTAMP_NTZ",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMP_LTZ",
}


_WHOLE_OR_DECIMAL = re.compile(r"DECIMAL.*|U?(TINY|SMALL|BIG|HUGE)INT|U?INTEGER")


@dataclass
class Variable:
    value: Any
    type: str  # DuckDB's name of the type
    created: dt.datetime
    updated: dt.datetime

    @property
    def kind(self) -> str:
        """The type as SHOW VARIABLES names it."""
        if self.type in _TEMPORAL:
            return _TEMPORAL[self.type].lower()
        if self.type == "BOOLEAN":
            return "boolean"
        if self.type in ("DOUBLE", "FLOAT"):
            return "real"
        if _WHOLE_OR_DECIMAL.fullmatch(self.type):
            return "fixed"
        return "text"

    @property
    def text(self) -> str:
        """The value as SHOW VARIABLES and GETVARIABLE print it."""
        if isinstance(self.value, bool):
            return "true" if self.value else "false"
        if isinstance(self.value, decimal.Decimal):
            return format(self.value, "f")
        if isinstance(self.value, dt.datetime):
            return self.value.isoformat(sep=" ")
        return "" if self.value is None else str(self.value)


Variables = dict[str, Variable]


def assignments(statement: exp.Set) -> tuple[list[str], list[exp.Expression]] | None:
    """The names and the value expressions of ``SET a = 1`` or ``SET (a, b) = (1, 2)``."""
    items = statement.expressions
    if statement.args.get("unset") or statement.args.get("tag") or len(items) != 1:
        return None
    assignment = items[0].this
    if not isinstance(assignment, exp.EQ):
        return None
    targets, values = assignment.this, assignment.expression
    if isinstance(targets, exp.Tuple):
        if not isinstance(values, exp.Tuple) or len(values.expressions) != len(targets.expressions):
            raise errors.syntax_error("SET needs as many values as it names variables.")
        targets, values = targets.expressions, values.expressions
    else:
        targets, values = [targets], [values]
    if not all(isinstance(target, exp.Column) and not target.table for target in targets):
        return None
    return [target.name.upper() for target in targets], values


def unset_names(statement: exp.Expression) -> list[str] | None:
    """The variables an UNSET names; sqlglot reads the statement as an expression."""
    if (
        isinstance(statement, exp.Alias)
        and isinstance(statement.this, exp.Column)
        and statement.this.name.upper() == "UNSET"
        and not statement.this.table
    ):
        return [statement.alias.upper()]
    if isinstance(statement, exp.Anonymous) and statement.name.upper() == "UNSET":
        names = statement.expressions
        if names and all(isinstance(name, exp.Column) and not name.table for name in names):
            return [name.name.upper() for name in names]
    return None


def substitute(statement: exp.Expression, variables: Variables) -> exp.Expression:
    """Write the session's variables into a statement; return the statement to run."""
    for node in list(statement.find_all(exp.Parameter)):
        if not isinstance(node.this, exp.Var):
            continue  # $1 is a column by position: see sfemu.sql.positional
        name = node.name.upper()
        if name not in variables:
            raise errors.SnowflakeError(
                "002211",
                "02000",
                f"SQL compilation error:\nSession variable '${name}' does not exist",
            )
        value = _literal(variables[name])
        parent = node.parent
        if isinstance(parent, exp.Select) and node.arg_key == "expressions":
            # An unaliased $A is a column named $A.
            value = exp.alias_(value, exp.to_identifier(f"${name}", quoted=True))
        if isinstance(parent, exp.TableFromRows):
            # TABLE($name) is IDENTIFIER($name) in a FROM clause.
            parent.replace(exp.Table(this=exp.DynamicIdentifier(this=value)))
            continue
        node.replace(value)
    for node in list(statement.find_all(exp.Anonymous)):
        if node.name.upper() == "GETVARIABLE" and len(node.expressions) == 1:
            argument = node.expressions[0]
            if not argument.is_string:
                raise errors.unsupported("GETVARIABLE of anything but a literal name")
            found = variables.get(argument.name)  # names are kept in upper case
            node.replace(exp.Null() if found is None else exp.Literal.string(found.text))
    for node in list(statement.find_all(exp.DynamicIdentifier)):
        _identify(node)
    return statement


# Where a bind stands for a name or a setting and not for a value of a query:
# IDENTIFIER(?), ON_ERROR = ? of a COPY, LOCATION => ? of INFER_SCHEMA, the stage of a PUT.
_WRITTEN_IN = (exp.DynamicIdentifier, exp.CopyParameter, exp.Kwarg, exp.Put)


def bind_identifiers(statement: exp.Expression, params: list) -> list:
    """Write the binds that are not values of a query into the statement; return the rest."""
    # Depth first is the order the binds are written in.
    placeholders = list(statement.find_all(exp.Placeholder, bfs=False))
    if not any(isinstance(placeholder.parent, _WRITTEN_IN) for placeholder in placeholders):
        return params
    left = []
    for placeholder, value in zip(placeholders, params, strict=False):
        if not isinstance(placeholder.parent, _WRITTEN_IN):
            left.append(value)
        elif isinstance(value, bool):
            placeholder.replace(exp.Boolean(this=value))
        elif isinstance(value, int | float | decimal.Decimal):
            placeholder.replace(exp.Literal.number(str(value)))
        else:
            placeholder.replace(exp.Literal.string(str(value)))
    return left + params[len(placeholders) :]


def _identify(node: exp.DynamicIdentifier) -> None:
    """IDENTIFIER('name'): the name of a table or a column, given as text."""
    if not isinstance(node.this, exp.Literal) or not node.this.is_string:
        raise errors.unsupported("IDENTIFIER of anything but a string or a session variable")
    text = node.this.name
    parent = node.parent
    try:
        if isinstance(parent, exp.Table) and node.arg_key == "this":
            named = normalize_identifiers(exp.to_table(text, dialect=_SNOWFLAKE), _SNOWFLAKE)
            for part in ("this", "db", "catalog"):
                parent.set(part, named.args.get(part))
            return
        column = normalize_identifiers(exp.to_column(text, dialect=_SNOWFLAKE), _SNOWFLAKE)
    except ParseError as exc:
        raise errors.syntax_error(f"'{text}' is not a valid identifier.") from exc
    node.replace(column)


def _literal(variable: Variable) -> exp.Expression:
    value = variable.value
    if variable.type in _TEMPORAL:
        kind = exp.DataType.build(_TEMPORAL[variable.type], dialect=_SNOWFLAKE)
        if value is None:
            return exp.cast(exp.Null(), kind)
        return exp.cast(exp.Literal.string(value.isoformat()), kind)
    if value is None:
        return exp.Null()
    if isinstance(value, bool):
        return exp.Boolean(this=value)
    if isinstance(value, float):
        return exp.cast(exp.Literal.number(repr(value)), exp.DataType.build("DOUBLE"))
    if isinstance(value, int | decimal.Decimal):
        number = exp.Literal.number(
            str(abs(value)) if isinstance(value, int) else format(abs(value), "f")
        )
        return exp.Neg(this=number) if value < 0 else number
    if isinstance(value, str):
        return exp.Literal.string(value)
    raise errors.unsupported(f"a session variable of type {variable.type}")
