"""Connection boundary shared by API replicas and offline workers."""

import os
from collections.abc import Iterator
from contextlib import closing, contextmanager
from threading import BoundedSemaphore

import psycopg

from services.control_plane.repositories.errors import (
    PersistenceError,
    PersistenceNotConfiguredError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork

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
        raise PersistenceError("Control-plane connection budget exhausted")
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
