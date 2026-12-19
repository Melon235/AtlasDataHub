"""Limit contention on hot report commands without queuing on a database connection."""

import random
from collections.abc import Callable
from time import monotonic, sleep
from typing import TypeVar

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.services.capacity import Capacity, CapacityExceeded
from services.control_plane.services.report_sources import guarded
from services.control_plane.services.transactions import Factory, identity

T = TypeVar("T")


class _Busy(Exception):
    pass


def try_enter(tx: Tx, scope: str) -> bool:
    return tx.records.try_gate(int(identity("report-admission", scope)[:15], 16))


def enter(tx: Tx, scope: str) -> None:
    if not try_enter(tx, scope):
        raise _Busy


def retry_busy(run: Callable[[], T]) -> T:
    deadline = monotonic() + 4
    interval = 0.002
    while True:
        try:
            return run()
        except _Busy:
            # The snapshot and connection have already been released.
            if monotonic() >= deadline:
                raise CapacityExceeded from None
            sleep(random.uniform(interval / 2, interval))
            interval = min(0.05, interval * 2)


class ReportAdmission:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory
        self.stripes = tuple(Capacity(1) for _ in range(32))
        self.transactions = Capacity(4)

    def run(self, scope: str, work: Callable[[Tx], T]) -> T:
        def attempt(tx: Tx) -> T:
            enter(tx, scope)
            return work(tx)

        def run() -> T:
            with self.transactions.admit():
                return guarded(self.factory, attempt)

        with self.stripes[int(identity(scope)[:8], 16) % len(self.stripes)].admit():
            return retry_busy(run)
