"""Rotate three UPDATE joins on disjoint 100-order pages in a disposable ledger."""

import os
import secrets
from itertools import permutations
from time import perf_counter
from unittest.mock import patch

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import DictRow
from psycopg.types.json import Jsonb

from services.control_plane.database import ControlPool
from services.control_plane.repositories.records import PostgresRecords
from services.control_plane.schemas.finance import Position
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.finance import FinanceService
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_posting_plan import _nodes
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import scenario
from tests.stage15.support import CONTROLLER
from tests.stage17.quarter import PeriodInput, summary
from tests.stage17.support import deliver, intake

pytestmark = pytest.mark.integration


def _alternative(strategy: str) -> sql.Composed:
    columns = sql.SQL(",").join(
        sql.SQL("{}=src.{}").format(sql.Identifier(f), sql.Identifier(f))
        for f in Position.model_fields
        if f != "record_id"
    )
    predicates = {
        "reference": sql.SQL("dst.record_id=src.record_id"),
        "array": sql.SQL(
            "dst.book_id=%s AND dst.order_id=ANY(%s::bigint[]) "
            "AND dst.book_id=src.book_id AND dst.order_id=src.order_id "
            "AND dst.record_id IS NOT DISTINCT FROM src.record_id"
        ),
    }
    return sql.SQL(
        'UPDATE "finance_positions" AS dst SET {} FROM '
        'jsonb_populate_recordset(NULL::"finance_positions",%s) AS src '
        "WHERE {} AND dst.version=src.version-1 RETURNING dst.record_id"
    ).format(columns, predicates[strategy])


def test_position_update_plan(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    count = int(os.environ.get("ATLAS_TEST_PLAN_ORDERS", "1800"))
    stats = os.environ.get("ATLAS_TEST_PLAN_STATS", "fresh")
    if count not in (1800, 10800) or stats not in ("fresh", "analyzed"):
        raise ValueError("Use 1800 or 10800 orders and fresh or analyzed statistics")
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")

    def log(line: str) -> None:
        if reporter:
            reporter.write_line(f"updates stats={stats} orders={count} " + line)

    stream = PeriodInput(9, count)
    driver = publish_orders(resource, pipeline, env, count)
    pool = ControlPool(isolated[0], size=1)
    pool.open()
    request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(pool.uow, lambda: cipher)
    with scenario(pool.uow, driver) as case:
        ref = stream.prepare(case, svc, lambda _: None)
    api = intake(pool.uow)
    deliver(api, svc.get(CONTROLLER, ref).book, *stream.batches())
    with psycopg.connect(isolated[0]) as con:
        assert con.info.dbname == "control_plane"
        if stats == "analyzed":
            con.execute("ANALYZE finance_positions")
        estimate = con.execute(
            "SELECT reltuples FROM pg_class WHERE oid='finance_positions'::regclass"
        ).fetchone()
        assert estimate is not None
        log(f"estimated_rows={int(estimate[0])}")
    # Each strategy appears equally often in each position. No warm-up
    # exclusions. Each real write executes exactly once, inside the worker UoW.
    order = [s for group in permutations(("reference", "array", "natural")) for s in group]
    variants = {s: _alternative(s) for s in ("reference", "array")}
    timings: dict[str, list[float]] = {"reference": [], "array": [], "natural": []}
    original = PostgresRecords._rows
    seen = 0

    def measure(
        store: PostgresRecords, query: sql.Composed, params: tuple[object, ...]
    ) -> list[DictRow]:
        nonlocal seen
        if not query.as_string().startswith('UPDATE "finance_positions" AS dst'):
            return original(store, query, params)
        strategy = order[seen % len(order)]
        seen += 1
        data = params[0]
        assert isinstance(data, Jsonb) and len(data.obj) == 100
        assert params[1:] == (ref,)
        if strategy == "reference":
            query, params = variants[strategy], (data,)
        elif strategy == "array":
            query = variants[strategy]
            params += ([r["order_id"] for r in data.obj],)
        if not timings[strategy]:
            explain = sql.SQL("EXPLAIN (FORMAT JSON) {}").format(query)
            plan = original(store, explain, params)[0]["QUERY PLAN"][0]["Plan"]
            log(f"strategy={strategy} nodes={','.join(_nodes(plan))}")
        start = perf_counter()
        rows = original(store, query, params)
        timings[strategy].append(perf_counter() - start)
        assert {r["record_id"] for r in rows} == {item["record_id"] for item in data.obj}
        return rows

    worker = DeliveryWorker(pool.uow, max_parts=1)
    with patch.object(PostgresRecords, "_rows", measure):
        for _ in range(stream.parts):
            assert worker.tick()
        assert not worker.tick()
    stream.finish(svc, ref)
    for name, measurements in timings.items():
        assert len(measurements) * 3 == stream.parts
        log(f"strategy={name} n={len(measurements)} " + summary(measurements))
    with psycopg.connect(isolated[0]) as con:
        assert con.execute("""
            SELECT count(*),count(*) FILTER(WHERE state='MATCHED' AND payment_count=1
                AND gross=1200 AND payments=1200 AND refunds=200 AND returned=200)
            FROM finance_positions
        """).fetchone() == (count, count)
        assert con.execute(
            "SELECT count(*),count(DISTINCT entry->>'event_id') FROM finance_postings"
        ).fetchone() == (2 * count, 2 * count)
        assert con.execute("SELECT count(*) FROM finance_posted_parts").fetchone() == (
            stream.parts,
        )
