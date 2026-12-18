"""Versioned relational rows on the same transaction as the catalog and audit log."""

from collections.abc import Callable
from typing import Protocol, TypeVar

from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    EntityNotFoundError,
    PersistenceError,
    TransactionRequiredError,
)
from services.control_plane.repositories.postgres import SqlConnection, database_errors
from services.control_plane.schemas.operations import VersionedRecord

R = TypeVar("R", bound=VersionedRecord)
Rows = dict[tuple[str, str], VersionedRecord]


class RecordRepository(Protocol):
    def find(self, model: type[R], key: str) -> R | None: ...
    def get(self, model: type[R], key: str) -> R: ...
    def add(self, item: VersionedRecord) -> None: ...
    def save(self, item: VersionedRecord) -> None: ...


class _Read:
    def find(self, model: type[R], key: str) -> R | None:
        raise NotImplementedError

    def get(self, model: type[R], key: str) -> R:
        item = self.find(model, key)
        if item is None:
            raise EntityNotFoundError("Operation not found")
        return item


class MemoryRecords(_Read):
    def __init__(self, current: Callable[[], Rows]) -> None:
        self._current = current

    def find(self, model: type[R], key: str) -> R | None:
        result = self._current().get((model.table, key))
        return model.model_validate(result) if result is not None else None

    def add(self, item: VersionedRecord) -> None:
        rows = self._current()
        key = (item.table, item.record_id)
        if key in rows or item.version != 1:
            raise EntityConflictError
        rows[key] = type(item).model_validate(item)

    def save(self, item: VersionedRecord) -> None:
        rows = self._current()
        key = (item.table, item.record_id)
        previous = rows.get(key)
        if previous is None or previous.version != item.version - 1:
            raise ConcurrentWriteConflictError
        rows[key] = type(item).model_validate(item)


def _values(item: VersionedRecord, fields: list[str]) -> tuple[object, ...]:
    item = type(item).model_validate(item)
    data = item.model_dump(mode="json")
    return tuple(Jsonb(data[name]) if name in item.json_fields else data[name] for name in fields)


class PostgresRecords(_Read):
    def __init__(self, connection: SqlConnection) -> None:
        self._connection = connection

    def _rows(self, query: sql.Composed, params: tuple[object, ...]) -> list[DictRow]:
        with database_errors():
            if self._connection.info.transaction_status != TransactionStatus.INTRANS:
                raise TransactionRequiredError
            with self._connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute(query, params)
                return cursor.fetchall()

    @staticmethod
    def _decode(model: type[R], row: DictRow) -> R:
        try:
            return model.model_validate(row)
        except ValidationError:
            raise PersistenceError("Invalid stored control-plane record") from None

    def find(self, model: type[R], key: str) -> R | None:
        query = sql.SQL("SELECT * FROM {} WHERE record_id=%s").format(sql.Identifier(model.table))
        rows = self._rows(query, (key,))
        return self._decode(model, rows[0]) if rows else None

    def add(self, item: VersionedRecord) -> None:
        if item.version != 1:
            raise EntityConflictError
        fields = list(type(item).model_fields)
        query = sql.SQL(
            "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING RETURNING 1"
        ).format(
            sql.Identifier(item.table),
            sql.SQL(",").join(map(sql.Identifier, fields)),
            sql.SQL(",").join(sql.Placeholder() for _ in fields),
        )
        if not self._rows(query, _values(item, fields)):
            raise EntityConflictError

    def save(self, item: VersionedRecord) -> None:
        fields = [f for f in type(item).model_fields if f != "record_id"]
        query = sql.SQL("UPDATE {} SET {} WHERE record_id=%s AND version=%s RETURNING 1").format(
            sql.Identifier(item.table),
            sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(f)) for f in fields),
        )
        if not self._rows(query, (*_values(item, fields), item.record_id, item.version - 1)):
            raise ConcurrentWriteConflictError
