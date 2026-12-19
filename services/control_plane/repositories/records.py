"""Versioned relational rows on the same transaction as the catalog and audit log."""

from collections.abc import Callable, Sequence
from datetime import UTC, datetime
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
    IdempotencyConflictError,
    PersistenceError,
    TransactionRequiredError,
)
from services.control_plane.repositories.postgres import SqlConnection, database_errors
from services.control_plane.repositories.queue_health import (
    DELIVERY_HEALTH,
    QUEUE_HEALTH,
    DeliverySample,
    QueueSample,
    memory_deliveries,
    memory_health,
)
from services.control_plane.schemas.deliveries import MAX_PARTS, Delivery, DeliveryPart, PartStamp
from services.control_plane.schemas.exports import ExportPart, Retention
from services.control_plane.schemas.finance import Position, Posting
from services.control_plane.schemas.jobs import KINDS, Job, Outbox, WorkerLane, assigned_lane
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.quota import Charge
from services.control_plane.schemas.reports import DisputeFanout
from services.control_plane.schemas.subscriptions import Alarm, Fanout

R = TypeVar("R", bound=VersionedRecord)
Rows = dict[tuple[str, str], VersionedRecord]
PURGE_BATCH = 32


class RecordRepository(Protocol):
    def now(self) -> datetime: ...
    def queue_health(self) -> list[QueueSample]: ...
    def delivery_health(self) -> list[DeliverySample]: ...
    def try_gate(self, key: int) -> bool: ...
    def delivery_candidates(self) -> list[tuple[str, str, str]]: ...
    def take_due(self, model: type[R], *, lane: WorkerLane = "all") -> R | None: ...
    def page(
        self,
        model: type[R],
        filters: dict[str, str],
        *,
        after: str = "",
        limit: int = 100,
        unexpired_at: datetime | None = None,
    ) -> list[R]: ...
    def find(self, model: type[R], key: str) -> R | None: ...
    def get(self, model: type[R], key: str) -> R: ...
    def shared(self, model: type[R], key: str) -> R: ...
    def add(self, item: VersionedRecord) -> None: ...
    def add_many(self, items: Sequence[VersionedRecord]) -> None: ...
    def lookup(self, model: type[R], keys: Sequence[str]) -> dict[str, R]: ...
    def save_many(self, items: Sequence[VersionedRecord]) -> None: ...
    def insert_new(self, item: VersionedRecord) -> bool: ...
    def part_index(self, delivery: str, first: int, through: int) -> list[PartStamp]: ...
    def part_for_byte(self, ref: str, offset: int) -> ExportPart: ...
    def purge_parts(self, ref: str) -> int: ...
    def positions_for_orders(self, book: str, orders: Sequence[int]) -> dict[str, Position]: ...
    def discard_orders(self, ref: str) -> list[Position]: ...
    def save(self, item: VersionedRecord) -> None: ...


def _validate(
    model: type[VersionedRecord], filters: dict[str, str], limit: int, at: datetime | None
) -> None:
    if (
        not 1 <= limit <= 201
        or not filters
        or not set(filters) <= model.model_fields.keys()
        or (at is not None and "expires_at" not in model.model_fields)
    ):
        raise PersistenceError("Invalid workflow page")


def _check_batch(items: Sequence[VersionedRecord]) -> None:
    if not 1 <= len(items) <= 200 or any(
        type(row) is not type(items[0]) or row.version != 1 for row in items
    ):
        raise PersistenceError("Invalid new record batch")


def _check_range(first: int, through: int) -> None:
    if not 1 <= first <= through <= MAX_PARTS:
        raise PersistenceError("Out of range delivery page")


def _check_orders(orders: Sequence[int]) -> None:
    if (
        not 1 <= len(orders) <= 200
        or len(set(orders)) != len(orders)
        or any(type(n) is not int or not 1 <= n < 2**63 for n in orders)
    ):
        raise PersistenceError("Invalid order batch")


def _check_keys(keys: Sequence[str]) -> None:
    if not 1 <= len(keys) <= 200 or len(set(keys)) != len(keys):
        raise PersistenceError("Invalid key batch")


def _check_updates(items: Sequence[VersionedRecord]) -> None:
    _check_keys([r.record_id for r in items])
    if any(type(row) is not type(items[0]) or row.version < 2 for row in items):
        raise PersistenceError("Invalid update batch")
    if isinstance(items[0], Position):
        if any(
            not isinstance(item, Position) or item.book_id != items[0].book_id for item in items
        ):
            raise PersistenceError("A position batch must belong to the same book")
        _check_orders([item.order_id for item in items if isinstance(item, Position)])


class _Records:
    def add_many(self, items: Sequence[VersionedRecord]) -> None:
        _check_batch(items)
        for item in items:
            self.add(item)

    def insert_new(self, item: VersionedRecord) -> bool:
        raise NotImplementedError

    def add(self, item: VersionedRecord) -> None:
        if not self.insert_new(item):
            if isinstance(item, Posting):
                raise IdempotencyConflictError
            raise EntityConflictError

    def find(self, model: type[R], key: str) -> R | None:
        raise NotImplementedError

    def get(self, model: type[R], key: str) -> R:
        item = self.find(model, key)
        if item is None:
            raise EntityNotFoundError("Operation not found")
        return item


class MemoryRecords(_Records):
    def __init__(self, current: Callable[[], Rows]) -> None:
        self._current = current

    def shared(self, model: type[R], key: str) -> R:
        return self.get(model, key)

    def try_gate(self, key: int) -> bool:
        # The memory UoW serializes commits through a store-wide revision.
        self._current()
        return True

    def queue_health(self) -> list[QueueSample]:
        return memory_health(self._current().values(), self.now())

    def delivery_health(self) -> list[DeliverySample]:
        return memory_deliveries(self._current().values(), self.now())

    def part_index(self, delivery: str, first: int, through: int) -> list[PartStamp]:
        _check_range(first, through)
        return sorted(
            (
                part.stamp()
                for part in self._current().values()
                if isinstance(part, DeliveryPart)
                and part.delivery_id == delivery
                and first <= part.ordinal <= through
            ),
            key=lambda p: p.ordinal,
        )

    def now(self) -> datetime:
        self._current()
        return datetime.now(UTC)

    def part_for_byte(self, ref: str, offset: int) -> ExportPart:
        for row in self._current().values():
            if (
                isinstance(row, ExportPart)
                and row.export_id == ref
                and row.byte_start <= offset < row.byte_start + row.length
            ):
                return row
        raise PersistenceError("Missing export bytes")

    def positions_for_orders(self, book: str, orders: Sequence[int]) -> dict[str, Position]:
        _check_orders(orders)
        wanted = set(orders)
        return {
            r.record_id: r
            for r in self._current().values()
            if isinstance(r, Position) and r.book_id == book and r.order_id in wanted
        }

    def discard_orders(self, ref: str) -> list[Position]:
        rows = self._current()
        batch = sorted(
            (
                item
                for item in rows.values()
                if isinstance(item, Position)
                and item.book_id == ref
                and item.version == 1
                and item.has_sale
            ),
            key=lambda item: item.order_id,
        )[:1000]
        for row in batch:
            del rows[(Position.table, row.record_id)]
        return batch

    def purge_parts(self, ref: str) -> int:
        rows = self._current()
        batch = self.page(ExportPart, {"export_id": ref}, limit=PURGE_BATCH)
        for item in batch:
            del rows[(ExportPart.table, item.record_id)]
        return len(batch)

    def delivery_candidates(self) -> list[tuple[str, str, str]]:
        now = self.now()
        rows = sorted(
            (
                row
                for row in self._current().values()
                if isinstance(row, Delivery) and row.state == "READY" and row.ready_at <= now
            ),
            key=lambda row: (row.ready_at, row.record_id),
        )
        return [(row.tenant, row.book_id, row.record_id) for row in rows[:64]]

    def take_due(self, model: type[R], *, lane: WorkerLane = "all") -> R | None:
        now = self.now()
        candidates = []
        # Compatibility workers dispatch every event but never execute an export.
        job_lanes = ("critical", "notifications") if lane == "all" else (lane,)
        for item in self._current().values():
            if isinstance(item, Job) and assigned_lane(item.kind) not in job_lanes:
                continue
            if isinstance(item, Outbox) and lane != "all" and item.lane != lane:
                continue
            if (
                not isinstance(item, (Job, Outbox, Charge, Alarm, Fanout, DisputeFanout, Retention))
                or item.table != model.table
            ):
                continue
            if item.ready_at <= now and item.state in (
                ("HELD",)
                if isinstance(item, Retention)
                else ("PENDING",)
                if isinstance(item, Outbox)
                else ("WAITING", "RESERVED", "SENT")
                if isinstance(item, Charge)
                else ("WAITING",)
                if isinstance(item, (Alarm, Fanout, DisputeFanout))
                else ("RUNNING", "READY", "RETRY")
            ):
                candidates.append(item)
        if not candidates:
            return None
        return model.model_validate(min(candidates, key=lambda r: (r.ready_at, r.record_id)))

    def find(self, model: type[R], key: str) -> R | None:
        result = self._current().get((model.table, key))
        return model.model_validate(result) if result is not None else None

    def page(
        self,
        model: type[R],
        filters: dict[str, str],
        *,
        after: str = "",
        limit: int = 100,
        unexpired_at: datetime | None = None,
    ) -> list[R]:
        _validate(model, filters, limit, unexpired_at)
        rows = []
        for (name, key), item in sorted(self._current().items()):
            if (
                name != model.table
                or key <= after
                or any(getattr(item, f) != v for f, v in filters.items())
            ):
                continue
            if unexpired_at is not None and item.model_dump()["expires_at"] <= unexpired_at:
                continue
            rows.append(model.model_validate(item))
            if len(rows) >= limit:
                break
        return rows

    def insert_new(self, item: VersionedRecord) -> bool:
        rows = self._current()
        key = (item.table, item.record_id)
        if item.version != 1:
            raise EntityConflictError
        if key in rows:
            return False
        rows[key] = type(item).model_validate(item)
        return True

    def lookup(self, model: type[R], keys: Sequence[str]) -> dict[str, R]:
        _check_keys(keys)
        return {k: row for k in keys if (row := self.find(model, k)) is not None}

    def save_many(self, items: Sequence[VersionedRecord]) -> None:
        _check_updates(items)
        for row in items:
            self.save(row)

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


class PostgresRecords(_Records):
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

    def try_gate(self, key: int) -> bool:
        # Nonblocking: for a contended SERIALIZABLE transaction the caller must
        # release this snapshot before it waits and obtains a new one.
        rows = self._rows(
            sql.SQL("SELECT pg_try_advisory_xact_lock(%s::bigint) AS acquired").format(), (key,)
        )
        if len(rows) != 1 or type(rows[0]["acquired"]) is not bool:
            raise PersistenceError("Invalid control transaction gate")
        return bool(rows[0]["acquired"])

    def delivery_health(self) -> list[DeliverySample]:
        try:
            return [DeliverySample.model_validate(row) for row in self._rows(DELIVERY_HEALTH, ())]
        except ValidationError:
            raise PersistenceError("Invalid settlement queue snapshot") from None

    def queue_health(self) -> list[QueueSample]:
        # The metrics endpoint owns a dedicated read-only transaction.
        self._rows(sql.SQL("SELECT set_config('statement_timeout', '1500ms', true)").format(), ())
        try:
            return [QueueSample.model_validate(r) for r in self._rows(QUEUE_HEALTH, ())]
        except ValidationError:
            raise PersistenceError("Unknown job category in operational snapshot") from None

    def part_index(self, delivery: str, first: int, through: int) -> list[PartStamp]:
        _check_range(first, through)
        rows = self._rows(
            sql.SQL(
                "SELECT ordinal,digest,totals FROM finance_delivery_parts "
                "WHERE delivery_id=%s AND ordinal BETWEEN %s AND %s ORDER BY ordinal"
            ).format(),
            (delivery, first, through),
        )
        try:
            return [PartStamp.model_validate(row) for row in rows]
        except ValidationError:
            raise PersistenceError("Invalid part metadata") from None

    def now(self) -> datetime:
        result = self._rows(sql.SQL("SELECT clock_timestamp() AS db_time").format(), ())[0][
            "db_time"
        ]
        if not isinstance(result, datetime) or result.tzinfo is None:
            raise PersistenceError("Control-plane clock unavailable")
        return result

    def part_for_byte(self, ref: str, offset: int) -> ExportPart:
        query = sql.SQL(
            "SELECT * FROM export_parts WHERE export_id=%s AND byte_start<=%s ORDER BY byte_start DESC LIMIT 1"
        ).format()
        rows = self._rows(query, (ref, offset))
        if not rows:
            raise PersistenceError("Missing export bytes")
        part = self._decode(ExportPart, rows[0])
        if offset >= part.byte_start + part.length:
            raise PersistenceError("Discontinuous export")
        return part

    def discard_orders(self, ref: str) -> list[Position]:
        query = sql.SQL(
            "DELETE FROM finance_positions WHERE record_id IN ("
            "SELECT record_id FROM finance_positions WHERE book_id=%s AND version=1 "
            "AND has_sale ORDER BY order_id LIMIT 1000) RETURNING *"
        ).format()
        return [self._decode(Position, row) for row in self._rows(query, (ref,))]

    def purge_parts(self, ref: str) -> int:
        query = sql.SQL(
            "DELETE FROM export_parts WHERE record_id IN (SELECT record_id FROM export_parts "
            "WHERE export_id=%s ORDER BY ordinal LIMIT %s) RETURNING 1"
        ).format()
        return len(self._rows(query, (ref, PURGE_BATCH)))

    def delivery_candidates(self) -> list[tuple[str, str, str]]:
        rows = self._rows(
            sql.SQL(
                "SELECT tenant,book_id,record_id FROM finance_deliveries "
                "WHERE state='READY' AND ready_at<=statement_timestamp() "
                "ORDER BY ready_at,record_id LIMIT 64"
            ).format(),
            (),
        )
        return [(r["tenant"], r["book_id"], r["record_id"]) for r in rows]

    def take_due(self, model: type[R], *, lane: WorkerLane = "all") -> R | None:
        state: sql.Composable
        if model.table == Outbox.table:
            state = sql.SQL("state='PENDING'")
            if lane != "all":
                state = sql.SQL("{} AND lane={}").format(state, sql.Literal(lane))
        elif model.table == Charge.table:
            state = sql.SQL("state IN ('WAITING','RESERVED','SENT')")
        elif model.table in (Alarm.table, Fanout.table, DisputeFanout.table):
            state = sql.SQL("state='WAITING'")
        elif model.table == Retention.table:
            state = sql.SQL("state='HELD'")
        elif model.table == Job.table:
            route = (
                sql.SQL("kind<>'REPORT_EXPORT'")
                if lane == "all"
                else sql.SQL("kind IN ({})").format(
                    sql.SQL(",").join(map(sql.Literal, KINDS[lane]))
                )
            )
            state = sql.SQL("state IN ('READY','RETRY','RUNNING') AND {}").format(route)
        else:
            raise PersistenceError("Not a queue")
        query = sql.SQL(
            "SELECT * FROM {} WHERE {} AND ready_at<=statement_timestamp() ORDER BY ready_at,record_id LIMIT 1 FOR UPDATE SKIP LOCKED"
        ).format(sql.Identifier(model.table), state)
        rows = self._rows(query, ())
        return self._decode(model, rows[0]) if rows else None

    def shared(self, model: type[R], key: str) -> R:
        """Fence publication against concurrent revocation or pointer changes."""
        query = sql.SQL("SELECT * FROM {} WHERE record_id=%s FOR SHARE").format(
            sql.Identifier(model.table)
        )
        rows = self._rows(query, (key,))
        if not rows:
            raise EntityNotFoundError("Operation not found")
        return self._decode(model, rows[0])

    def find(self, model: type[R], key: str) -> R | None:
        query = sql.SQL("SELECT * FROM {} WHERE record_id=%s").format(sql.Identifier(model.table))
        rows = self._rows(query, (key,))
        return self._decode(model, rows[0]) if rows else None

    def page(
        self,
        model: type[R],
        filters: dict[str, str],
        *,
        after: str = "",
        limit: int = 100,
        unexpired_at: datetime | None = None,
    ) -> list[R]:
        _validate(model, filters, limit, unexpired_at)
        where: list[sql.Composable] = [sql.SQL("{}=%s").format(sql.Identifier(f)) for f in filters]
        params: list[object] = list(filters.values())
        if unexpired_at is not None:
            where.append(sql.SQL("expires_at>%s"))
            params.append(unexpired_at)
        query = sql.SQL(
            "SELECT * FROM {} WHERE {} AND record_id>%s ORDER BY record_id LIMIT %s"
        ).format(sql.Identifier(model.table), sql.SQL(" AND ").join(where))
        return [self._decode(model, row) for row in self._rows(query, (*params, after, limit))]

    def insert_new(self, item: VersionedRecord) -> bool:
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
        return bool(self._rows(query, _values(item, fields)))

    def add_many(self, items: Sequence[VersionedRecord]) -> None:
        _check_batch(items)
        fields = list(type(items[0]).model_fields)
        model = type(items[0])
        if model in (Position, Posting):
            # Preserve Pydantic validation; transmit one recordset instead of
            # binding thousands of individual values for every fresh page.
            data = [model.model_validate(item).model_dump(mode="json") for item in items]
            columns = sql.SQL(",").join(map(sql.Identifier, fields))
            clause = sql.SQL("ON CONFLICT DO NOTHING") if model is Posting else sql.SQL("")
            statement = sql.SQL(
                "INSERT INTO {0} ({1}) SELECT {1} FROM jsonb_populate_recordset(NULL::{0},%s) "
                "{2} RETURNING 1"
            ).format(sql.Identifier(model.table), columns, clause)
            if len(self._rows(statement, (Jsonb(data),))) != len(items):
                if model is Posting:
                    raise IdempotencyConflictError
                raise PersistenceError("Incomplete order import")
            return
        placeholders = sql.SQL("({})").format(sql.SQL(",").join(sql.Placeholder() for _ in fields))
        query = sql.SQL("INSERT INTO {} ({}) VALUES {} RETURNING 1").format(
            sql.Identifier(items[0].table),
            sql.SQL(",").join(map(sql.Identifier, fields)),
            sql.SQL(",").join(placeholders for _ in items),
        )
        if len(self._rows(query, tuple(v for row in items for v in _values(row, fields)))) != len(
            items
        ):
            raise PersistenceError("Incomplete new record batch")

    def lookup(self, model: type[R], keys: Sequence[str]) -> dict[str, R]:
        _check_keys(keys)
        query = sql.SQL("SELECT * FROM {} WHERE record_id = ANY(%s)").format(
            sql.Identifier(model.table)
        )
        return {
            row["record_id"]: self._decode(model, row) for row in self._rows(query, (list(keys),))
        }

    def positions_for_orders(self, book: str, orders: Sequence[int]) -> dict[str, Position]:
        _check_orders(orders)
        query = sql.SQL(
            "SELECT * FROM finance_positions WHERE book_id=%s AND order_id=ANY(%s::bigint[])"
        ).format()
        return {
            r["record_id"]: self._decode(Position, r)
            for r in self._rows(query, (book, list(orders)))
        }

    def save_many(self, items: Sequence[VersionedRecord]) -> None:
        _check_updates(items)
        model = type(items[0])
        data = [model.model_validate(r).model_dump(mode="json") for r in items]
        updates = sql.SQL(",").join(
            sql.SQL("{}=src.{}").format(sql.Identifier(f), sql.Identifier(f))
            for f in model.model_fields
            if f != "record_id"
        )
        where = sql.SQL("dst.record_id=src.record_id")
        params: tuple[object, ...] = (Jsonb(data),)
        if model is Position:
            # Join on the physical business key used to load this page. Also
            # compare the immutable identity before applying any version change.
            # The source already enumerates the exact order IDs. Adding ANY
            # here can cause a repeated bitmap scan on freshly loaded books.
            where = sql.SQL(
                "dst.book_id=%s AND dst.book_id=src.book_id AND dst.order_id=src.order_id "
                "AND dst.record_id IS NOT DISTINCT FROM src.record_id"
            )
            params += (data[0]["book_id"],)
        query = sql.SQL(
            "UPDATE {} AS dst SET {} FROM jsonb_populate_recordset(NULL::{},%s) AS src "
            "WHERE {} AND dst.version=src.version-1 RETURNING dst.record_id"
        ).format(sql.Identifier(model.table), updates, sql.Identifier(model.table), where)
        if len(self._rows(query, params)) != len(items):
            raise ConcurrentWriteConflictError

    def save(self, item: VersionedRecord) -> None:
        fields = [f for f in type(item).model_fields if f != "record_id"]
        query = sql.SQL("UPDATE {} SET {} WHERE record_id=%s AND version=%s RETURNING 1").format(
            sql.Identifier(item.table),
            sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(f)) for f in fields),
        )
        if not self._rows(query, (*_values(item, fields), item.record_id, item.version - 1)):
            raise ConcurrentWriteConflictError
