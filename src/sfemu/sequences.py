"""Sequences: ``CREATE SEQUENCE``, ``seq.NEXTVAL`` and identity columns.

The counters are kept here and not in DuckDB, whose own sequences cannot change
their step and cannot be dropped while a column default reads them. A reference
to a sequence becomes a call of ``sf_nextval('<id>')``, a function DuckDB calls
back into this module for, a batch of rows at a time. The id is the sequence's
own and outlives a rename, so a column default or a view keeps following it.

An ``AUTOINCREMENT`` / ``IDENTITY`` column is a column whose default reads a
sequence with no name. Such a sequence is never dropped: a clone or a renamed
copy of the table shares it with the original.

As in Snowflake a value, once handed out, is gone: a rolled back transaction
does not give it back.
"""

from __future__ import annotations

import datetime as dt
import re
import threading
import uuid
from dataclasses import dataclass

import duckdb
import pyarrow as pa

from sfemu import errors

FUNCTION = "system.main.sf_nextval"

SequenceKey = tuple[str, str, str]

_CALL = re.compile(r"sf_nextval\('([0-9a-f]+)'\)")


@dataclass
class Sequence:
    id: str
    start: int
    increment: int
    next: int
    created: dt.datetime
    ordered: bool = False
    comment: str | None = None
    # (database, schema, name); None for the sequence behind an identity column.
    key: SequenceKey | None = None

    def describe(self) -> str:
        """How DESCRIBE TABLE and SHOW COLUMNS print a default that reads this sequence."""
        if self.key is not None:
            return ".".join(self.key) + ".NEXTVAL"
        order = "ORDER" if self.ordered else "NOORDER"
        return f"IDENTITY START {self.start} INCREMENT {self.increment} {order}"


class Sequences:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_id: dict[str, Sequence] = {}
        self._by_key: dict[SequenceKey, Sequence] = {}

    def install(self, connection: duckdb.DuckDBPyConnection) -> None:
        connection.create_function(
            "sf_nextval", self._take, ["VARCHAR"], "BIGINT", type="arrow", side_effects=True
        )

    def _take(self, ids: pa.Array) -> pa.Array:
        """The next values of the sequences named row by row; one sequence in practice."""
        wanted = ids.to_pylist()
        values: list[int | None] = []
        with self._lock:
            if wanted and wanted.count(wanted[0]) == len(wanted):
                sequence = self._known(wanted[0])
                step, count = sequence.increment, len(wanted)
                values = list(range(sequence.next, sequence.next + step * count, step))
                sequence.next += step * count
            else:
                for wanted_id in wanted:
                    sequence = self._known(wanted_id)
                    values.append(sequence.next)
                    sequence.next += sequence.increment
        return pa.array(values, type=pa.int64())

    def _known(self, sequence_id: str | None) -> Sequence:
        sequence = self._by_id.get(sequence_id or "")
        if sequence is None:
            raise ValueError("Sequence does not exist or not authorized.")
        return sequence

    def _new(self, start: int, increment: int, ordered: bool) -> Sequence:
        if increment == 0:
            raise errors.SnowflakeError(
                "002087",
                "42601",
                "SQL compilation error:\nInvalid value [0] for sequence increment; it must be "
                "a non-zero integer.",
            )
        created = dt.datetime.now(dt.UTC).replace(microsecond=0)
        sequence = Sequence(uuid.uuid4().hex, start, increment, start, created, ordered)
        self._by_id[sequence.id] = sequence
        return sequence

    def create(
        self,
        key: SequenceKey,
        start: int = 1,
        increment: int = 1,
        ordered: bool = False,
        comment: str | None = None,
    ) -> Sequence:
        """A new sequence under a name; one already there under it is replaced."""
        with self._lock:
            sequence = self._new(start, increment, ordered)
            sequence.key, sequence.comment = key, comment
            old = self._by_key.pop(key, None)
            if old is not None:
                del self._by_id[old.id]
            self._by_key[key] = sequence
            return sequence

    def identity(self, start: int = 1, increment: int = 1, ordered: bool = False) -> Sequence:
        """The sequence behind one identity column."""
        with self._lock:
            return self._new(start, increment, ordered)

    def get(self, key: SequenceKey) -> Sequence | None:
        return self._by_key.get(key)

    def drop(self, key: SequenceKey) -> None:
        with self._lock:
            sequence = self._by_key.pop(key, None)
            if sequence is not None:
                del self._by_id[sequence.id]

    def rename(self, old: SequenceKey, new: SequenceKey) -> None:
        with self._lock:
            sequence = self._by_key.pop(old)
            sequence.key = new
            self._by_key[new] = sequence

    def drop_namespace(self, database: str, schema: str | None = None) -> None:
        """A database or a schema is gone, and its sequences with it."""
        for key in list(self._by_key):
            if key[0] == database and schema in (None, key[1]):
                self.drop(key)

    def listed(self, database: str | None, schema: str | None) -> list[Sequence]:
        found = [
            sequence
            for key, sequence in self._by_key.items()
            if database in (None, key[0]) and schema in (None, key[1])
        ]
        return sorted(found, key=lambda sequence: sequence.key or ())

    def default_text(self, default: str | None) -> tuple[str | None, str]:
        """A column default as Snowflake prints it: (default, autoincrement)."""
        found = _CALL.search(default or "")
        sequence = self._by_id.get(found.group(1)) if found else None
        if found is None:
            return default, ""
        if sequence is None:
            return None, ""  # the sequence was dropped from under the column
        if sequence.key is None:
            return None, sequence.describe()
        return sequence.describe(), ""
