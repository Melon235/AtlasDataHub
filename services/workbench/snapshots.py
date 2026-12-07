"""Immutable SQLite generations shared by governed readers."""

import re
import sqlite3
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from typing import Any

from services.control_plane.seed import LocalQueryDataset
from services.control_plane.services.shadow_swap_service import (
    ShadowSwapError,
    ShadowSwapReceipt,
    WarehouseSwapOperations,
)
from services.warehouse.shadow_swap import InMemoryWarehouseShadowSwapper, TableData


def _identifier(name: str) -> str:
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", name):
        raise ValueError("INVALID_LIVE_SCHEMA")
    return '"' + name + '"'


@dataclass(frozen=True)
class _Generation:
    number: int
    summary_rows: tuple[tuple[Any, ...], ...] | None


class WorkbenchWarehouse(InMemoryWarehouseShadowSwapper, LocalQueryDataset):
    def __init__(
        self, parent: Path | None = None, *, committed: Callable[[str, str], bool] | None = None
    ) -> None:
        super().__init__()
        self._directory = TemporaryDirectory(prefix="atlas-warehouse-", dir=parent)
        self.directory = Path(self._directory.name)
        self.generation = 0
        self._publication = Lock()
        self._committed = committed
        self._trace: str | None = None
        self._candidate: tuple[_Generation, str] | None = None
        self._pins: Counter[int] = Counter()
        self._closed = False
        self._schema: dict[str, tuple[str, ...]] = {}

    def initialize(self, tables: Mapping[str, TableData]) -> None:
        with self._writer:
            if self.generation:
                raise ValueError("Warehouse already initialized")
            for name, (columns, rows) in tables.items():
                super().put_live_table(name, columns, rows)
                self._schema[name] = tuple(columns)
            self._publish()

    def _path(self, generation: int) -> Path:
        return self.directory / f"{generation}.sqlite"

    def _build_generation(self) -> _Generation:
        if self._closed or self._uncertain:
            raise ShadowSwapError("SWAP_EXECUTION_FAILED")
        nxt = self.generation + 1
        path = self._path(nxt)
        summary = "derived.east_sales_summary"
        summary_rows = None
        path.touch(mode=0o600, exist_ok=False)
        try:
            with closing(sqlite3.connect(path)) as db, db:
                for name in self.list_live_tables():
                    table = _identifier(name.split(".")[1])
                    _, (columns, rows), _ = self._tables[name]
                    if self._schema and columns != self._schema.get(name):
                        raise ValueError("INVALID_LIVE_SCHEMA")
                    fields = ", ".join(_identifier(c) for c in columns)
                    db.execute(f"CREATE TABLE {table} ({fields})")
                    db.executemany(
                        f"INSERT INTO {table} VALUES ({','.join('?' for _ in columns)})", rows
                    )
                if summary in self._tables:
                    db.execute("DELETE FROM east_sales_summary")
                    db.execute(
                        "INSERT INTO east_sales_summary (region,amount,scope_marker) SELECT region,SUM(amount),scope_marker FROM sales_orders_masked WHERE region='east' GROUP BY region,scope_marker"
                    )
                    summary_rows = tuple(db.execute("SELECT * FROM east_sales_summary"))
        except BaseException:
            path.unlink(missing_ok=True)
            raise
        return _Generation(nxt, summary_rows)

    def _activate(self, ready: _Generation) -> None:
        # Called under the publication lock with a fully closed immutable database.
        summary = "derived.east_sales_summary"
        if ready.summary_rows is not None:
            token, (fields_before, _), seal = self._tables[summary]
            self._tables[summary] = token, (fields_before, ready.summary_rows), seal
        old = self.generation
        self.generation = ready.number
        if old and not self._pins[old]:
            self._path(old).unlink()

    def _publish(self, swap_token: str | None = None) -> None:
        ready = self._build_generation()
        with self._publication:
            if self._trace is not None and swap_token is not None:
                self._candidate = ready, swap_token
            else:
                self._activate(ready)

    @contextmanager
    def serialized(
        self, *, staging_table: str, target_derived_table: str, trace_id: str
    ) -> Iterator[WarehouseSwapOperations]:
        with (
            self._writer,
            super().serialized(
                staging_table=staging_table,
                target_derived_table=target_derived_table,
                trace_id=trace_id,
            ) as lease,
        ):
            if self._trace is not None:
                raise ShadowSwapError("SWAP_LOCK_TIMEOUT")
            self._trace = trace_id
            try:
                yield lease
            except BaseException:
                with self._publication:
                    if self._candidate:
                        # Failed without confirmed compensation. Refuse further reads.
                        self._uncertain.add(target_derived_table)
                raise
            else:
                with self._publication:
                    if self._candidate:
                        ready, token = self._candidate
                        if self._committed and not self._committed(trace_id, token):
                            self._uncertain.add(target_derived_table)
                            raise ShadowSwapError("COMPENSATION_REQUIRED")
                        self._activate(ready)
            finally:
                with self._publication:
                    self._candidate = None
                    self._trace = None

    def put_live_table(
        self, name: str, columns: Sequence[str], rows: Sequence[Sequence[Any]]
    ) -> None:
        with self._writer:
            old = self._tables.get(name)
            super().put_live_table(name, columns, rows)
            try:
                self._publish()
            except BaseException:
                if old:
                    self._tables[name] = old
                else:
                    del self._tables[name]
                raise

    def atomic_swap(
        self,
        *,
        staging_table: str,
        target_derived_table: str,
        swap_token: str,
        quality_seal: str | None = None,
    ) -> ShadowSwapReceipt:
        with self._writer:
            receipt = super().atomic_swap(
                staging_table=staging_table,
                target_derived_table=target_derived_table,
                swap_token=swap_token,
                quality_seal=quality_seal,
            )
            try:
                self._publish(swap_token)
            except BaseException:
                super().rollback_swap(receipt)
                raise
            return receipt

    def rollback_swap(self, receipt: ShadowSwapReceipt) -> None:
        with self._writer:
            super().rollback_swap(receipt)
            if self._trace is not None:
                with self._publication:
                    if self._candidate:
                        self._path(self._candidate[0].number).unlink()
                        self._candidate = None
                return
            try:
                self._publish()
            except BaseException:
                self._uncertain.add(receipt.target_derived_table)
                raise

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        with self._publication:
            if self._closed or self._uncertain or not self.generation:
                raise ShadowSwapError("SWAP_EXECUTION_FAILED")
            gen = self.generation
            if self._candidate and self._trace and self._committed:
                ready, token = self._candidate
                # COMMIT can be visible before its acknowledgement reaches the writer.
                if self._committed(self._trace, token):
                    gen = ready.number
            self._pins[gen] += 1
        try:
            uri = self._path(gen).as_uri() + "?mode=ro&immutable=1"
            with closing(sqlite3.connect(uri, uri=True)) as db:
                db.execute("ATTACH DATABASE ? AS derived", (uri,))
                db.execute("PRAGMA query_only=ON")
                yield db
        finally:
            with self._publication:
                self._pins[gen] -= 1
                if self._pins[gen] == 0:
                    del self._pins[gen]
                    if gen != self.generation and not (
                        self._candidate and self._candidate[0].number == gen
                    ):
                        self._path(gen).unlink()
                if self._closed and not self._pins:
                    self._directory.cleanup()

    def close(self) -> None:
        with self._writer, self._publication:
            self._closed = True
            if not self._pins:
                self._directory.cleanup()
