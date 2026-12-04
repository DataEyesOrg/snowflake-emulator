"""Stages: where files wait to be loaded, and the files themselves.

The files of every internal stage are kept in one directory of the emulator's
own. A driver does not send a file through the SQL connection: it asks where
to put it and then talks to cloud storage directly. The emulator answers that
the stage is a Google Cloud Storage bucket found at the emulator's own address
(see ``sfemu.server.app``), which every driver can be told, and so the same
HTTP server takes the upload.

Three kinds of stage, as in Snowflake: a named one (``@my_stage``), the one
every user has (``@~``) and the one every table has (``@%my_table``).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import re
import secrets
import shutil
import tempfile
import threading
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from sfemu import errors

StageKey = tuple[str, str, str]

NAMED = "named"
USER = "user"
TABLE = "table"

_SNOWFLAKE = "snowflake"


@dataclass
class StagedFile:
    name: str  # the path inside the stage, with no leading slash
    size: int
    md5: str
    digest: str | None  # the SHA-256 the driver computed before compressing
    modified: dt.datetime
    stored: Path


@dataclass
class Stage:
    id: str
    kind: str
    created: dt.datetime
    key: StageKey | None = None  # of a named stage, or of the table of a table stage
    user: str | None = None
    temporary: bool = False
    comment: str | None = None
    url: str | None = None  # an external stage's
    # FILE_FORMAT and the copy options the stage was created with.
    file_format: dict[str, Any] = field(default_factory=dict)
    files: dict[str, StagedFile] = field(default_factory=dict)

    @property
    def prefix(self) -> str:
        """What LIST and COPY print before the path of a file of this stage."""
        return f"{self.key[2].lower()}/" if self.kind == NAMED and self.key else ""


@dataclass
class Location:
    """A stage and a path inside it: what ``@stage/path`` names."""

    stage: Stage
    path: str


@dataclass
class Reference:
    """``@stage/path`` as written, before the stage is looked up."""

    kind: str
    name: exp.Table | None  # the stage, or the table of a table stage
    path: str


_REFERENCE = re.compile(r'@(?P<name>~|(?:"(?:[^"]|"")*"|[^/"])*)(?:/(?P<path>.*))?$', re.DOTALL)


def parse_reference(text: str) -> Reference:
    """Read ``@~/path``, ``@%table/path`` or ``@db.schema.stage/path``."""
    found = _REFERENCE.match(text.strip())
    if found is None or not found.group("name"):
        raise errors.syntax_error(f"'{text}' is not a stage location.")
    name, path = found.group("name"), found.group("path") or ""
    if name == "~":
        return Reference(USER, None, path)
    kind = NAMED
    if "%" in name:
        # @%table, or @db.schema.%table
        head, _, tail = name.rpartition("%")
        if head and not head.endswith("."):
            raise errors.syntax_error(f"'{text}' is not a stage location.")
        kind, name = TABLE, head + tail
    try:
        table = normalize_identifiers(exp.to_table(name, dialect=_SNOWFLAKE), _SNOWFLAKE)
    except ParseError as exc:
        raise errors.syntax_error(f"'{text}' is not a stage location.") from exc
    return Reference(kind, table, path)


class Stages:
    def __init__(self, root: str | None = None) -> None:
        self._owned = root is None
        self._root = Path(root or tempfile.mkdtemp(prefix="sfemu-stages-"))
        self._root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._by_id: dict[str, Stage] = {}
        self._named: dict[StageKey, Stage] = {}
        self._of_table: dict[StageKey, Stage] = {}
        self._of_user: dict[str, Stage] = {}
        # What a driver must present to read or write a file: see the module text.
        self.access_token = secrets.token_urlsafe(32)

    def close(self) -> None:
        if self._owned:
            shutil.rmtree(self._root, ignore_errors=True)

    # Stages ----------------------------------------------------------------

    def _new(self, kind: str, **given: Any) -> Stage:
        created = dt.datetime.now(dt.UTC).replace(microsecond=0)
        stage = Stage(uuid.uuid4().hex, kind, created, **given)
        self._by_id[stage.id] = stage
        return stage

    def create(self, key: StageKey, **given: Any) -> Stage:
        """A new named stage; one already there under the name is replaced."""
        with self._lock:
            old = self._named.pop(key, None)
            if old is not None:
                self._discard(old)
            stage = self._new(NAMED, key=key, **given)
            self._named[key] = stage
            return stage

    def named(self, key: StageKey) -> Stage | None:
        return self._named.get(key)

    def of_user(self, user: str) -> Stage:
        with self._lock:
            if user not in self._of_user:
                self._of_user[user] = self._new(USER, user=user)
            return self._of_user[user]

    def of_table(self, key: StageKey) -> Stage:
        with self._lock:
            if key not in self._of_table:
                self._of_table[key] = self._new(TABLE, key=key)
            return self._of_table[key]

    def by_id(self, stage_id: str) -> Stage | None:
        return self._by_id.get(stage_id)

    def _discard(self, stage: Stage) -> None:
        self._by_id.pop(stage.id, None)
        shutil.rmtree(self._root / stage.id, ignore_errors=True)

    def drop(self, key: StageKey) -> None:
        with self._lock:
            stage = self._named.pop(key, None)
            if stage is not None:
                self._discard(stage)

    def drop_table(self, key: StageKey) -> None:
        """A table is gone, and its stage with it."""
        with self._lock:
            stage = self._of_table.pop(key, None)
            if stage is not None:
                self._discard(stage)

    def move_table(self, old: StageKey, new: StageKey) -> None:
        with self._lock:
            stage = self._of_table.pop(old, None)
            if stage is not None:
                stage.key = new
                self._of_table[new] = stage

    def drop_namespace(self, database: str, schema: str | None = None) -> None:
        for known in (self._named, self._of_table):
            for key in list(known):
                if key[0] == database and schema in (None, key[1]):
                    with self._lock:
                        self._discard(known.pop(key))

    def listed(self, database: str | None, schema: str | None) -> list[Stage]:
        found = [
            stage
            for key, stage in self._named.items()
            if database in (None, key[0]) and schema in (None, key[1])
        ]
        return sorted(found, key=lambda stage: stage.key or ())

    # Files -----------------------------------------------------------------

    def write(self, stage: Stage, name: str, data: bytes, digest: str | None = None) -> StagedFile:
        name = name.lstrip("/")
        if not name or name.endswith("/"):
            raise errors.bad_request("a staged file needs a name")
        directory = self._root / stage.id
        directory.mkdir(parents=True, exist_ok=True)
        # The name is the driver's; on disk the file goes by a name of our own.
        stored = directory / hashlib.sha1(name.encode()).hexdigest()
        stored.write_bytes(data)
        staged = StagedFile(
            name,
            len(data),
            hashlib.md5(data).hexdigest(),
            digest,
            dt.datetime.now(dt.UTC).replace(microsecond=0),
            stored,
        )
        with self._lock:
            stage.files[name] = staged
        return staged

    def remove(self, stage: Stage, name: str) -> None:
        with self._lock:
            staged = stage.files.pop(name, None)
        if staged is not None:
            staged.stored.unlink(missing_ok=True)

    def find(self, location: Location, pattern: str | None = None) -> list[StagedFile]:
        """The files at a location, by name: those whose path starts with it.

        ``pattern`` is a regular expression the whole path must match, the
        stage's own prefix included, as Snowflake's PATTERN does.
        """
        try:
            wanted = re.compile(pattern, re.DOTALL) if pattern is not None else None
        except re.error as exc:
            raise errors.syntax_error(f"Invalid regular expression '{pattern}': {exc}") from exc
        with self._lock:
            files = sorted(location.stage.files.values(), key=lambda staged: staged.name)
        return [
            staged
            for staged in files
            if staged.name.startswith(location.path)
            and (wanted is None or wanted.fullmatch(location.stage.prefix + staged.name))
        ]
