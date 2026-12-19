"""Connection boundary shared by API replicas and offline workers."""

import os
from collections.abc import Iterator
from contextlib import closing, contextmanager
from threading import BoundedSemaphore
from typing import Any

import psycopg
from psycopg_pool import ConnectionPool, PoolTimeout, TooManyRequests

from services.control_plane.repositories.errors import (
    ConnectionBudgetExhausted,
    PersistenceError,
    PersistenceNotConfiguredError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.instrumentation import measure

_limit = int(os.getenv("ATLAS_CONTROL_DB_SLOTS", "10"))
if not 1 <= _limit <= 256:
    raise ValueError("ATLAS_CONTROL_DB_SLOTS must be in [1, 256]")
_slots = BoundedSemaphore(_limit)


@contextmanager
def control_uow() -> Iterator[ControlPlaneUnitOfWork]:
    dsn = os.environ.get("CONTROL_PLANE_POSTGRES_DSN", "").strip()
    if not dsn:
        raise PersistenceNotConfiguredError
    if not _slots.acquire(timeout=2):
        raise ConnectionBudgetExhausted
    try:
        with closing(psycopg.connect(dsn, autocommit=False, connect_timeout=5)) as conn:
            if conn.info.dbname != "control_plane":
                raise PersistenceError
            with PostgresControlPlaneUnitOfWork(conn) as uow:
                yield uow
    except psycopg.Error:
        raise PersistenceError from None
    finally:
        _slots.release()


class ControlPool:
    """One API lifespan owns a bounded pool. Only the UoW controls commit and rollback."""

    def __init__(self, dsn: str, *, size: int | None = None) -> None:
        self.size = _limit if size is None else size
        if type(self.size) is not int or not 1 <= self.size <= 256:
            raise ValueError("Invalid database connection budget")
        if not dsn.strip():
            raise PersistenceNotConfiguredError
        self._dsn = dsn
        self._pool: ConnectionPool[psycopg.Connection[tuple[Any, ...]]] | None = None

    def open(self) -> None:
        if self._pool is not None:
            raise PersistenceError
        self._pool = ConnectionPool(
            self._dsn,
            min_size=0,
            max_size=self.size,
            timeout=2,
            max_waiting=64,
            max_idle=60,
            kwargs={"autocommit": False, "connect_timeout": 5},
            open=True,
        )

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    @contextmanager
    def uow(self) -> Iterator[ControlPlaneUnitOfWork]:
        pool = self._pool
        if pool is None:
            raise PersistenceNotConfiguredError
        try:
            with measure("db.checkout"):
                conn = pool.getconn()
            try:
                if conn.info.dbname != "control_plane":
                    raise PersistenceError
                with measure("db.transaction"), PostgresControlPlaneUnitOfWork(conn) as tx:
                    yield tx
            finally:
                pool.putconn(conn)
        except (PoolTimeout, TooManyRequests):
            raise ConnectionBudgetExhausted from None
        except psycopg.Error:
            raise PersistenceError from None
