"""Observe successful worker commits on the same host clock as HTTP arrivals."""

import multiprocessing
import os
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from multiprocessing.connection import Connection
from time import perf_counter
from unittest.mock import patch

from services.control_plane.database import ControlPool
from services.control_plane.repositories.errors import ConcurrentWriteConflictError
from services.control_plane.repositories.records import PostgresRecords
from services.control_plane.schemas.deliveries import PostedPart
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.services.capacity import CapacityExceeded
from services.control_plane.services.delivery_work import DeliveryWorker
from services.instrumentation import Operation, current


@dataclass
class Attempts:
    transactions: Counter[str] = field(default_factory=Counter)
    pending: list[str] = field(default_factory=list)
    confirmed: dict[str, float] = field(default_factory=dict)
    intervals: list[float] = field(default_factory=list)
    acquisitions: list[float] = field(default_factory=list)
    gates: int = 0
    contended: int = 0

    @contextmanager
    def measure(self, operation: Operation) -> Iterator[None]:
        start = perf_counter()
        if operation == "db.checkout":
            yield
            self.acquisitions.append(perf_counter() - start)
        elif operation == "db.transaction":
            self.pending.clear()
            try:
                yield
            except ConcurrentWriteConflictError as exc:
                self.transactions[getattr(exc.__cause__, "sqlstate", "conflict")] += 1
                raise
            except Exception as exc:
                self.transactions[type(exc).__name__] += 1
                raise
            else:
                at = perf_counter()
                if self.pending:
                    self.intervals.append(at - start)
                    for slot in self.pending:
                        assert slot not in self.confirmed
                        self.confirmed[slot] = at
                else:
                    self.transactions["empty"] += 1
        else:
            yield


def _consumer(dsn: str, pipe: Connection) -> None:
    observer = Attempts()
    original = PostgresRecords.add
    try_gate = PostgresRecords.try_gate

    def gate(store: PostgresRecords, key: int) -> bool:
        entered = try_gate(store, key)
        observer.gates += 1
        observer.contended += int(not entered)
        return entered

    def observe(store: PostgresRecords, item: VersionedRecord) -> None:
        original(store, item)
        if isinstance(item, PostedPart):
            observer.pending.append(item.part_id)

    pool = ControlPool(dsn, size=1)
    token = current.set(observer)
    pool.open()
    try:
        with (
            patch.object(PostgresRecords, "add", observe),
            patch.object(PostgresRecords, "try_gate", gate),
        ):
            mode = os.environ.get("ATLAS_TEST_POSTING_MODE", "tenant")
            if mode == "reference":
                worker = DeliveryWorker(pool.uow)
            elif mode == "book":
                worker = DeliveryWorker(pool.uow, admission="book")
            elif mode == "single":
                worker = DeliveryWorker(pool.uow, max_parts=1)
            elif mode == "tenant":
                worker = DeliveryWorker(pool.uow, admission="tenant")
            else:
                raise ValueError("Invalid mode")
            pipe.send(os.getpid())
            deadline = perf_counter() + 1800
            while perf_counter() < deadline:
                try:
                    worked = worker.tick()
                except (ConcurrentWriteConflictError, CapacityExceeded):
                    observer.transactions["exhausted"] += 1
                    worked = False
                if pipe.poll(0 if worked else 0.5):
                    assert pipe.recv() == "stop"
                    pipe.send(observer)
                    return
            raise TimeoutError("Consumer test deadline")
    finally:
        current.reset(token)
        pool.close()
        pipe.close()


@contextmanager
def consumers(dsn: str, count: int) -> Iterator[list[Attempts]]:
    ctx = multiprocessing.get_context("spawn")
    active = []
    results: list[Attempts] = []
    try:
        for _ in range(count):
            parent, child = ctx.Pipe()
            proc = ctx.Process(target=_consumer, args=(dsn, child))
            proc.start()
            child.close()
            active.append((parent, proc))
        for parent, proc in active:
            assert parent.poll(60) and parent.recv() == proc.pid
        yield results
        for parent, proc in active:
            assert proc.is_alive()
            parent.send("stop")
        for parent, proc in active:
            assert parent.poll(30)
            result = parent.recv()
            assert isinstance(result, Attempts)
            results.append(result)
            proc.join(20)
            assert proc.exitcode == 0
    finally:
        for parent, proc in active:
            parent.close()
            if proc.is_alive():
                proc.terminate()
                proc.join(10)
