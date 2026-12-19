"""The same workload also runs against the Stage 13 tag for a before/after comparison."""

import os
from statistics import median
from time import perf_counter
from typing import Any
from unittest.mock import patch

import psycopg
import pytest
from fastapi.testclient import TestClient

from services.control_plane.database import ControlPool
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import AssetBindingSpec
from services.control_plane.schemas.jobs import Job, Notice
from services.control_plane.services.jobs import JobService
from services.control_plane.services.transactions import Factory, account_key
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import EMPLOYEE, INPUT, scenario, staff
from tests.stage12.support import issue
from tests.unit.test_data_mcp_tools_e2e import AUTH

pytestmark = pytest.mark.integration


def expand_catalog(factory: Factory, pipeline: Pipeline, previous: int, size: int) -> None:
    if not 1 <= previous <= size <= 5000:
        raise ValueError("Invalid catalog sample")
    with factory() as tx:
        asset = tx.data_assets.get_by_id(pipeline.asset.asset_id)
        for i in range(previous, size):
            name = f"other_asset_{i}"
            tx.data_assets.create(asset.model_copy(update={"asset_id": name, "asset_name": name}))
            tx.asset_bindings.create(
                AssetBindingSpec(
                    binding_id="binding_" + name,
                    asset_id=name,
                    domain_id="sales",
                    derived_warehouse_table="derived." + name,
                    masking_pushed_down=False,
                )
            )
        tx.commit()


def test_reporting_scale(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    people = int(os.getenv("ATLAS_TEST_REPORT_MEMBERS", "65"))
    orders = int(os.getenv("ATLAS_TEST_REPORT_ORDERS", "1001"))
    if not 1 <= people <= 5000 or not 1 <= orders <= 1000000:
        raise ValueError("Invalid reporting sample")
    driver = publish_orders(resource, pipeline, env, orders)
    db = ControlPool(isolated[0])
    db.open()
    request.addfinalizer(db.close)
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    assert reporter is not None
    emit = reporter.write_line
    with scenario(db.uow, driver) as case:
        service = case.service
        report = case.publish()
        ticket = case.prepare(report)
        owners = {account_key(EMPLOYEE)}
        for i in range(1, people):
            actor = staff(f"caller_{i}")
            assert service.dispute(actor, report, 1, "report-probe", INPUT).entity_id == ticket
            owners.add(account_key(actor))
        case.accept(ticket)
        jobs = JobService(db.uow)
        assert jobs.tick()
        calls = 0
        execute = psycopg.Cursor.execute

        def record(self: psycopg.Cursor[Any], *args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            assert self.connection.info.dbname == "control_plane"
            calls += 1
            return execute(self, *args, **kwargs)

        with patch.object(psycopg.Cursor, "execute", record):
            start = perf_counter()
            case.release(ticket)
            release_ms = 1000 * (perf_counter() - start)
        with db.uow() as tx:
            eager = bool(tx.records.page(Job, {"kind": "REPORT_NOTICE"}, limit=1))
        for _ in range(people):
            assert jobs.tick()
        elapsed = 1000 * (perf_counter() - start)
        assert not jobs.tick()
        delivered: list[str] = []
        with db.uow() as tx:
            after = ""
            while page := tx.records.page(Notice, {"kind": "REPORT_NOTICE"}, after=after):
                assert all(row.subject == ticket and row.subject_version == 6 for row in page)
                delivered.extend(row.owner for row in page)
                after = page[-1].record_id
        assert len(delivered) == people and set(delivered) == owners
        emit(
            f"close orders={orders} people={people} release_ms={release_ms:.2f} cursor_calls={calls} eager={int(eager)} inbox={len(delivered)} through_last_tick_ms={elapsed:.2f}"
        )

        app = create_control_plane_app(AUTH, db.uow, shared_sessions=True, report_service=service)
        auth = {"Authorization": issue(db.uow, staff("reader_probe"))}
        with TestClient(app) as client:
            previous = 1
            sizes = (1, 100, 500, 2000) if os.getenv("ATLAS_TEST_REPORT_FULL") == "1" else (1, 100)
            for size in sizes:
                expand_catalog(db.uow, pipeline, previous, size)
                previous = size
                samples: list[float] = []
                for i in range(23):
                    start = perf_counter()
                    res = client.get("/api/v1/reports/" + report, headers=auth)
                    latency = 1000 * (perf_counter() - start)
                    assert res.status_code == 200 and res.json()["amount_cents"] == orders * 1000
                    if i >= 3:
                        samples.append(latency)
                emit(
                    f"catalog assets={size} orders={orders} reads={len(samples)} median_ms={median(samples):.2f} p95_ms={sorted(samples)[18]:.2f}"
                )
