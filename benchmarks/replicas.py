"""Two spawned processes, real PostgreSQL snapshots and warehouse, optional shared Redis.

Called by the disposable integration suite after a masked test asset has been published.
Only aggregate metrics leave the test. No connection strings or credentials are logged.
"""

import asyncio
import multiprocessing
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from functools import partial
from threading import Barrier
from time import perf_counter
from uuid import uuid4

import psycopg

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import control_uow
from services.data_mcp.catalog import verify_publications
from services.data_mcp.execution import GovernedSqlExecutionEngine
from services.data_mcp.executor import PostgresWarehouseReadOnlyExecutor, WarehouseConnection
from services.data_mcp.shared_cache import RedisConnection, RedisSqlCache


@dataclass(frozen=True, repr=False)
class Burst:
    table: str
    namespace: str
    db: str
    redis: str
    key: bytes
    jwt_secret: str
    bearer: str
    requests: int = 25


@dataclass(frozen=True)
class Sample:
    pid: int
    reads: int
    ok: int
    misses: int
    latencies_ms: tuple[int, ...]
    traces: tuple[str, ...] = field(repr=False)
    reasons: tuple[str, ...] = ()


_barrier: Barrier


def _init(barrier: Barrier) -> None:
    global _barrier
    _barrier = barrier


async def _replica(b: Burst, shared: bool) -> Sample:
    auth = JwtAuthService(JwtAuthConfig(signing_secret=b.jwt_secret))
    p = SharedSessions(control_uow, lambda: auth).require(b.bearer)
    reads = 0

    def connect() -> WarehouseConnection:
        nonlocal reads
        reads += 1
        return psycopg.connect(b.db, connect_timeout=5)

    driver = PostgresWarehouseReadOnlyExecutor(
        connect, verify_publications=partial(verify_publications, control_uow)
    )
    cache = RedisSqlCache(RedisConnection(b.redis), b.key, b.namespace) if shared else None
    engine = GovernedSqlExecutionEngine(control_uow, driver, cache)
    traces = tuple(uuid4().hex for _ in range(b.requests))

    async def once(trace: str) -> tuple[bool, bool, int, str]:
        start = perf_counter()
        r = await engine.execute(
            raw_sql=f"SELECT SUM(amount) AS total FROM {b.table}", principal=p, trace_id=trace
        )
        ok = (
            r.status == "OK"
            and r.result is not None
            and r.result.row_count == 1
            and float(r.result.rows[0][0]) == 42
        )
        return ok, r.cache_status == "MISS", round((perf_counter() - start) * 1000), r.reason_code

    try:
        _barrier.wait(timeout=30)
        rows = await asyncio.gather(*(once(t) for t in traces))
        return Sample(
            os.getpid(),
            reads,
            sum(row[0] for row in rows),
            sum(row[1] for row in rows),
            tuple(row[2] for row in rows),
            traces,
            tuple(row[3] for row in rows if not row[0]),
        )
    finally:
        if cache:
            await cache.aclose()


def _run(burst: Burst, shared: bool) -> Sample:
    return asyncio.run(_replica(burst, shared))


def compare(burst: Burst) -> dict[str, list[Sample]]:
    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(
        max_workers=2, mp_context=ctx, initializer=_init, initargs=(ctx.Barrier(2),)
    ) as pool:
        return {
            name: list(pool.map(_run, (burst, burst), (shared, shared), timeout=90))
            for name, shared in (("local", False), ("redis", True))
        }
