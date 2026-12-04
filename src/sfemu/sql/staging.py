"""The statements about stages and their files: CREATE STAGE, PUT, GET, LIST, REMOVE.

PUT and GET move no file themselves. They answer with where the stage's files
are and how to reach them, and the driver does the transfer: see
:mod:`sfemu.stages`.
"""

from __future__ import annotations

import datetime as dt
import re
from typing import Any
from urllib.parse import quote

import pyarrow as pa
from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from sfemu import errors, files
from sfemu.engine import Engine
from sfemu.session import Session
from sfemu.stages import NAMED, TABLE, USER, Location, Stage, StagedFile, StageKey, parse_reference
from sfemu.types import Column, fixed_column, text_column

# What drivers are told to do with a file before sending it. The threshold is
# the size from which they would split an upload; Snowflake's own.
_PARALLEL = 4
_THRESHOLD = 209715200

_GET = re.compile(
    r"\s*(?P<stage>'[^']*'|\S+)\s+(?P<target>'file://[^']*'|file://\S+)(?P<rest>.*)$",
    re.IGNORECASE | re.DOTALL,
)
_REMOVE = re.compile(r"\s*(?P<stage>'[^']*'|\S+)(?P<rest>.*)$", re.DOTALL)
_OPTION = re.compile(
    r"\s*(?P<name>PATTERN|PARALLEL)\s*=\s*(?:'(?P<text>(?:[^']|'')*)'|(?P<number>\d+))",
    re.IGNORECASE,
)
_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

LIST_COLUMNS = [
    text_column("name"),
    fixed_column("size"),
    text_column("md5"),
    text_column("last_modified"),
]
REMOVE_COLUMNS = [text_column("name"), text_column("result")]
TRANSFER_COLUMNS = [
    text_column("source"),
    text_column("target"),
    fixed_column("source_size"),
    fixed_column("target_size"),
    text_column("source_compression"),
    text_column("target_compression"),
    text_column("status"),
    text_column("message"),
]


def key_of(session: Session, table: exp.Table, what: str) -> StageKey:
    """The full name of an object a session names, by its current database and schema."""
    database, schema = table.catalog or session.database, table.db or session.schema
    if database is None or schema is None:
        missing = "database" if database is None else "schema"
        raise errors.SnowflakeError(
            "090105" if database is None else "090106",
            "22000",
            f"Cannot perform {what}. This session does not have a current {missing}. "
            f"Call 'USE {missing.upper()}', or use a qualified name.",
        )
    return database, schema, table.name


def locate(engine: Engine, session: Session, text: str, *, internal: bool = True) -> Location:
    """The stage and the path that ``@stage/path`` names for this session."""
    reference = parse_reference(text)
    if reference.kind == USER:
        return Location(engine.stages.of_user(session.user), reference.path)
    key = key_of(session, reference.name, "this operation")
    if reference.kind == TABLE:
        if engine.relation_kind(session.cursor, *key) != "TABLE":
            raise errors.object_not_found(f"Table '{key[2]}' does not exist or not authorized.")
        return Location(engine.stages.of_table(key), reference.path)
    stage = engine.stages.named(key)
    if stage is None:
        raise errors.object_not_found(f"Stage '{'.'.join(key)}' does not exist or not authorized.")
    if internal and stage.url is not None:
        raise errors.unsupported("files of an external stage")
    return Location(stage, reference.path)


def display_name(stage: Stage, staged: StagedFile) -> str:
    """A staged file as LIST, REMOVE and COPY name it."""
    return stage.prefix + staged.name


def _presigned(session: Session) -> bool:
    """Whether the driver must be given one ready-made URL per file.

    The Python connector before 5.0 puts "https://" before the address it is
    told the storage is at, and so cannot reach an emulator that speaks plain
    HTTP. It does take a URL signed for one file as it is, and asks for one
    per file when it is given no access token.
    """
    name, version = session.client
    return (
        name == "PythonConnector"
        and version.split(".")[0].isdigit()
        and int(version.split(".")[0]) < 5
    )


def _file_url(engine: Engine, stage: Stage, name: str) -> str:
    """The path and query of the URL of one staged file; the server adds its address."""
    return f"/stages/{stage.id}/{quote(name)}?token={engine.stages.access_token}"


def _stage_info(
    engine: Engine, session: Session, stage: Stage, path: str, upload: str | None = None
) -> dict[str, Any]:
    presigned = _presigned(session)
    # A bucket and a path in it; drivers want the slash even before an empty path.
    location = f"{stage.id}/{path.strip('/')}"
    return {
        "locationType": "GCS",
        "location": location,
        "path": location,
        "region": "local",
        "storageAccount": None,
        "isClientSideEncrypted": False,
        "creds": {} if presigned else {"GCS_ACCESS_TOKEN": engine.stages.access_token},
        "presignedUrl": _file_url(engine, stage, upload) if presigned and upload else None,
        # Filled in by the server, which knows the address the driver reached it at.
        "endPoint": None,
        "useVirtualUrl": False,
        "useRegionalUrl": False,
    }


def _local_path(url: str) -> str:
    text = url.strip().strip("'")
    if not text.lower().startswith("file://"):
        raise errors.syntax_error(f"'{text}' is not a file:// location.")
    return text[len("file://") :]


def _options(properties: exp.Properties | None) -> dict[str, Any]:
    found = {}
    for prop in properties.expressions if properties is not None else []:
        value = prop.args.get("value")
        if isinstance(value, exp.Boolean):
            found[prop.name.upper()] = bool(value.this)
        elif value is not None:
            found[prop.name.upper()] = value.name
    return found


def put(engine: Engine, session: Session, statement: exp.Put) -> dict[str, Any]:
    """PUT file://... @stage: tell the driver where to send the file."""
    target = statement.args["target"]
    if isinstance(target, exp.Placeholder):
        # The Python connector before 5.0 asks for the URL of each file by
        # sending the PUT again, and leaves out the bind its stage was given in.
        if session.last_put_target is None:
            raise errors.syntax_error("PUT needs a stage location.")
        text = session.last_put_target
    else:
        text = target.name
    location = locate(engine, session, text)
    session.last_put_target = text
    options = _options(statement.args.get("properties"))
    try:
        parallel = int(options.get("PARALLEL", _PARALLEL))
    except ValueError as exc:
        raise errors.syntax_error("PARALLEL takes a number.") from exc
    source = _local_path(statement.this.name)
    # The file a driver asking for a URL of its own means: it names the file
    # as it will be called in the stage.
    name = re.split(r"[/\\]", source)[-1]
    upload = None
    if name and not re.search(r"[*?\[]", name):
        upload = "/".join(part for part in (location.path.strip("/"), name) if part)
    return {
        "command": "UPLOAD",
        "src_locations": [source],
        "parallel": parallel,
        "threshold": _THRESHOLD,
        "autoCompress": options.get("AUTO_COMPRESS", True),
        "overwrite": options.get("OVERWRITE", False),
        "sourceCompression": str(options.get("SOURCE_COMPRESSION", "auto_detect")).lower(),
        "clientShowEncryptionParameter": False,
        "encryptionMaterial": None,
        "stageInfo": _stage_info(engine, session, location.stage, location.path, upload),
    }


def _text_options(rest: str, what: str) -> dict[str, str]:
    found = {m.group("name").upper(): m for m in _OPTION.finditer(rest)}
    if _OPTION.sub("", rest).strip():
        raise errors.syntax_error(f"{what}: unexpected '{_OPTION.sub('', rest).strip()}'.")
    return {
        name: (m.group("text") or "").replace("''", "'") if m.group("text") is not None
        else m.group("number")
        for name, m in found.items()
    }  # fmt: skip


def get(engine: Engine, session: Session, text: str) -> dict[str, Any]:
    """GET @stage file://...: tell the driver which files to fetch and from where."""
    found = _GET.match(text)
    if found is None:
        raise errors.syntax_error("GET takes a stage location and a file:// directory.")
    options = _text_options(found.group("rest"), "GET")
    location = locate(engine, session, found.group("stage").strip("'"))
    files = engine.stages.find(location, options.get("PATTERN"))
    urls = {}
    if _presigned(session):
        urls["presignedUrls"] = [_file_url(engine, location.stage, staged.name) for staged in files]
    return {
        **urls,
        "command": "DOWNLOAD",
        "src_locations": [staged.name for staged in files],
        "localLocation": _local_path(found.group("target")),
        "parallel": int(options.get("PARALLEL", _PARALLEL)),
        "encryptionMaterial": None,
        "stageInfo": _stage_info(engine, session, location.stage, ""),
    }


def _http_date(moment: dt.datetime) -> str:
    return (
        f"{_WEEKDAYS[moment.weekday()]}, {moment.day} {_MONTHS[moment.month - 1]} "
        f"{moment.year} {moment:%H:%M:%S} GMT"
    )


def list_files(
    engine: Engine, session: Session, statement: exp.Expression
) -> tuple[list[Column], list[list[Any]]]:
    """LIST @stage [PATTERN = '...']."""
    location = locate(engine, session, statement.this.name)
    pattern = statement.args.get("pattern")
    files = engine.stages.find(location, pattern.name if pattern is not None else None)
    rows = [
        [display_name(location.stage, staged), staged.size, staged.md5, _http_date(staged.modified)]
        for staged in files
    ]
    return LIST_COLUMNS, rows


def remove(engine: Engine, session: Session, text: str) -> tuple[list[Column], list[list[Any]]]:
    """REMOVE @stage [PATTERN = '...']."""
    found = _REMOVE.match(text)
    if found is None:
        raise errors.syntax_error("REMOVE takes a stage location.")
    options = _text_options(found.group("rest"), "REMOVE")
    location = locate(engine, session, found.group("stage").strip("'"))
    rows = []
    for staged in engine.stages.find(location, options.get("PATTERN")):
        engine.stages.remove(location.stage, staged.name)
        rows.append([display_name(location.stage, staged), "removed"])
    return REMOVE_COLUMNS, rows


def property_values(properties: list[exp.Expression]) -> dict[str, Any]:
    """``NAME = value`` pairs as written in FILE_FORMAT = (...) and the like."""
    found: dict[str, Any] = {}
    for prop in properties:
        if type(prop) is exp.Property:  # not its subclasses: TEMPORARY, COMMENT
            found[prop.name.upper()] = _value(prop.args.get("value"))
    return found


def _value(node: exp.Expression | None) -> Any:
    if node is None:
        return None
    if isinstance(node, exp.Boolean):
        return bool(node.this)
    if isinstance(node, exp.Tuple | exp.Paren):
        items = node.expressions if isinstance(node, exp.Tuple) else [node.this]
        return [_value(item) for item in items]
    if isinstance(node, exp.Literal) and not node.is_string:
        return int(node.this) if node.is_int else float(node.this)
    if isinstance(node, exp.Literal):
        return node.name
    if isinstance(node, exp.Neg):
        return -_value(node.this)
    return node.sql(dialect="snowflake").upper()  # a bare word: CSV, NONE, AUTO


def create_stage(session: Session, statement: exp.Create) -> dict[str, Any]:
    """What a CREATE STAGE says about the stage, as keyword arguments for the store."""
    given: dict[str, Any] = {"temporary": False}
    properties = statement.args.get("properties")
    for prop in properties.expressions if properties is not None else []:
        if isinstance(prop, exp.TemporaryProperty):
            given["temporary"] = True
        elif isinstance(prop, exp.SchemaCommentProperty):
            given["comment"] = prop.this.name
        elif isinstance(prop, exp.FileFormatProperty):
            if prop.this is not None:
                given["file_format"] = {"FORMAT_NAME": prop.this.name}
            else:
                given["file_format"] = property_values(prop.expressions)
        elif isinstance(prop, exp.Property) and prop.name.upper() == "URL":
            given["url"] = prop.args["value"].name
    return given


FILENAME = "METADATA$FILENAME"
ROW_NUMBER = "METADATA$FILE_ROW_NUMBER"
_METADATA = (
    (FILENAME, "VARCHAR"),
    (ROW_NUMBER, "BIGINT"),
    ("METADATA$FILE_CONTENT_KEY", "VARCHAR"),
    ("METADATA$FILE_LAST_MODIFIED", "TIMESTAMP"),
    ("METADATA$START_SCAN_TIME", "TIMESTAMP WITH TIME ZONE"),
)


def format_options(
    engine: Engine, session: Session, given: dict[str, Any] | None, stage: Stage | None = None
) -> dict[str, Any]:
    """The options a file is read with: the statement's, else the stage's, else CSV's."""
    given = given or (stage.file_format if stage is not None else None) or {}
    name = given.get("FORMAT_NAME")
    if name is not None:
        key = key_of(session, parse_name(str(name)), "this operation")
        found = engine.file_formats.get(key)
        if found is None:
            raise errors.object_not_found(
                f"File format '{'.'.join(key)}' does not exist or not authorized."
            )
        given = {**found.options, **{k: v for k, v in given.items() if k != "FORMAT_NAME"}}
    return files.resolve(given)


def parse_name(text: str) -> exp.Table:
    """A name given as text, with Snowflake's casing applied."""
    try:
        table = exp.to_table(text, dialect="snowflake")
    except ParseError as exc:
        raise errors.syntax_error(f"'{text}' is not a valid name.") from exc
    return normalize_identifiers(table, "snowflake")


def scan_table(
    read: list[tuple[StagedFile, files.Records]], width: int, started: dt.datetime
) -> tuple[list[str], list[str], pa.Table]:
    """The records of some staged files as one table: (column names, DuckDB types, values).

    The fields come first, as ``$1``, ``$2``, ...: text, or one JSON value for
    a semi-structured file. Then the METADATA$ columns Snowflake has.
    """
    is_variant = any(records.variant for _, records in read)
    width = max([width, 1, *[len(row) for _, records in read for row in records.rows]])
    columns: list[list[Any]] = [[] for _ in range(width + len(_METADATA))]
    for staged, records in read:
        for number, row in enumerate(records.rows, start=1):
            for index in range(width):
                columns[index].append(row[index] if index < len(row) else None)
            columns[width].append(staged.name)
            columns[width + 1].append(number)
            columns[width + 2].append(staged.md5)
            columns[width + 3].append(staged.modified.replace(tzinfo=None))
            columns[width + 4].append(started)
    names = [f"${n}" for n in range(1, width + 1)] + [name for name, _ in _METADATA]
    types = ["JSON" if is_variant else "VARCHAR"] * width + [kind for _, kind in _METADATA]
    arrow_types = [pa.string()] * width + [
        pa.string(),
        pa.int64(),
        pa.string(),
        pa.timestamp("us"),
        pa.timestamp("us", tz="UTC"),
    ]
    arrays = [
        pa.array(values, type=kind) for values, kind in zip(columns, arrow_types, strict=True)
    ]
    return names, types, pa.Table.from_arrays(arrays, names=[f"c{i}" for i in range(len(names))])


def inferred_schema(
    found: list[tuple[StagedFile, bytes]], options: dict[str, Any]
) -> tuple[list[str], list[str], pa.Table]:
    """INFER_SCHEMA: the columns the staged files have, as a table of its own."""
    columns: dict[str, tuple[str, bool, list[str]]] = {}
    for staged, data in found:
        try:
            described = files.schema(staged.name, data, options)
        except ValueError as exc:
            detail = f"Error in file '{staged.name}': {exc}"
            raise errors.SnowflakeError("100016", "22000", detail) from exc
        for name, kind, nullable in described:
            known = columns.setdefault(name, (kind, nullable, []))
            known[2].append(staged.name)
    names = ["COLUMN_NAME", "TYPE", "NULLABLE", "EXPRESSION", "FILENAMES", "ORDER_ID"]
    types = ["VARCHAR", "VARCHAR", "BOOLEAN", "VARCHAR", "VARCHAR", "BIGINT"]
    values = [
        [
            name,
            kind,
            nullable,
            f"${position}::{kind}" if options["TYPE"] == files.CSV else f'$1:"{name}"::{kind}',
            ", ".join(sorted(set(where))),
            position - 1,
        ]
        for position, (name, (kind, nullable, where)) in enumerate(columns.items(), start=1)
    ]
    arrow_types = [pa.string(), pa.string(), pa.bool_(), pa.string(), pa.string(), pa.int64()]
    arrays = [pa.array([row[i] for row in values], type=kind) for i, kind in enumerate(arrow_types)]
    return names, types, pa.Table.from_arrays(arrays, names=[f"c{i}" for i in range(len(names))])


def stage_kind(stage: Stage) -> str:
    if stage.url is not None:
        return "EXTERNAL"
    return "INTERNAL TEMPORARY" if stage.temporary else "INTERNAL"


__all__ = [
    "NAMED",
    "TRANSFER_COLUMNS",
    "create_stage",
    "display_name",
    "get",
    "key_of",
    "list_files",
    "locate",
    "property_values",
    "put",
    "remove",
    "stage_kind",
]
