"""Read plans and predicate-lock granularity on disposable control-plane rows only."""

import os
import secrets
from itertools import islice
from typing import Any
from unittest.mock import patch

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import DictRow

from services.control_plane.database import ControlPool
from services.control_plane.repositories.records import PostgresRecords
from services.control_plane.schemas.finance import SettlementBatch
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.finance import FinanceService
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import scenario
from tests.stage15.support import CONTROLLER
from tests.stage17.quarter import PeriodInput
from tests.stage17.support import deliver, intake

pytestmark = pytest.mark.integration


def _nodes(plan: dict[str, Any]) -> list[str]:
    label = str(plan["Node Type"]).replace(" ", "_")
    if "Index Name" in plan:
        label += "/" + str(plan["Index Name"])
    return [label] + [part for child in plan.get("Plans", []) for part in _nodes(child)]


def test_settlement_plan(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    count = int(os.environ.get("ATLAS_TEST_PERIOD_ORDERS", "1003"))
    if not 1001 <= count <= 100000:
        raise ValueError("Invalid plan fixture volume")
    driver = publish_orders(resource, pipeline, env, count, quarter=True)
    pool = ControlPool(isolated[0], size=3)
    pool.open()
    request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(pool.uow, lambda: cipher)
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    with scenario(pool.uow, driver) as case:
        for month in (7, 8, 9):
            stream = PeriodInput(month, count)
            ref = stream.prepare(case, svc, lambda text: None)
    with psycopg.connect(isolated[0]) as con:
        assert con.info.dbname == "control_plane"
        con.execute("ANALYZE finance_positions")
    # Two packets of 200 distinct orders. The query is taken directly from
    # the real repository. No interpolated plan, raw keys, or inputs are logged.
    a, b, c, d = islice(stream.batches(), 4)

    parts = [
        SettlementBatch(source="ERP", entries=(*x.entries[::2], *y.entries[::2]))
        for x, y in ((a, b), (c, d))
    ]
    api = intake(pool.uow)
    deliver(api, svc.get(CONTROLLER, ref).book, *parts)
    original = PostgresRecords._rows
    seen = set()

    def run(
        self: PostgresRecords, query: sql.Composed, params: tuple[object, ...]
    ) -> list[DictRow]:
        text = query.as_string()
        key = text.split()[0]
        target = "finance_positions" in text or "finance_postings" in text
        name = key + ("_positions" if "finance_positions" in text else "_postings")
        if not target or name in seen:
            return original(self, query, params)
        seen.add(name)
        # Planning only for writes. Execute the original DML exactly once.
        analyze = sql.SQL("ANALYZE,BUFFERS,TIMING OFF,") if key == "SELECT" else sql.SQL("")
        stmt = sql.SQL("EXPLAIN ({} FORMAT JSON) {}").format(analyze, query)
        plan = original(self, stmt, params)[0]["QUERY PLAN"][0]["Plan"]
        result = original(self, query, params)
        locks = original(
            self,
            sql.SQL("""
            SELECT relation::regclass::text AS rel,locktype, count(*) AS n FROM pg_locks
            WHERE pid=pg_backend_pid() AND mode='SIReadLock' AND
            (relation::regclass::text LIKE 'finance_positions%%' OR relation::regclass::text LIKE 'finance_postings%%')
            GROUP BY relation,locktype ORDER BY rel,locktype
        """).format(),
            (),
        )
        if reporter:
            reporter.write_line(
                f"plan volume={count * 3} step={name} binds={len(params)} nodes={','.join(_nodes(plan))} "
                f"actual_rows={plan.get('Actual Rows')} blocks={plan.get('Shared Hit Blocks')} locks="
                + ",".join(f"{row['rel']}/{row['locktype']}={row['n']}" for row in locks)
            )
        return result

    worker = DeliveryWorker(pool.uow)
    with patch.object(PostgresRecords, "_rows", run):
        assert worker.tick()
    if worker.tick():
        assert not worker.tick()
    assert svc.get(CONTROLLER, ref).book.events == 400
    assert {"SELECT_positions", "UPDATE_positions", "INSERT_postings"} <= seen
