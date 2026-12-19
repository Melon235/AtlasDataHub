"""An opt-in three-month run. All periods share one schema and unique journal."""

import os
import secrets
from time import perf_counter

import pytest

from services.control_plane.database import ControlPool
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
from tests.stage17.quarter import PeriodInput, verify_quarter

pytestmark = pytest.mark.integration


def test_quarter_delivery(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    rows = int(os.getenv("ATLAS_TEST_PERIOD_ORDERS", "1003"))
    if not 1001 <= rows <= 1_000_000:
        raise ValueError("Each period must have 1001..1000000 orders")
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")

    def log(line: str) -> None:
        if reporter:
            reporter.write_line("quarter " + line)

    legacy = os.getenv("ATLAS_TEST_REFERENCE_VERSION") == "16"
    if not legacy:
        from tests.stage17.volume import (
            compare_index,
            compare_verifier,
            run_delivery,
            storage,
            verify_links,
            verify_receipts,
        )

    controls = []
    start = perf_counter()
    driver = publish_orders(resource, pipeline, env, rows, quarter=True)
    log(f"published_s={perf_counter() - start:.2f} orders={3 * rows}")
    pool = ControlPool(isolated[0], size=6)
    pool.open()
    request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(pool.uow, lambda: cipher)
    with scenario(pool.uow, driver) as case:
        for month in (7, 8, 9):
            stream = PeriodInput(month, rows)
            ref = stream.prepare(case, svc, log)
            before = perf_counter()
            if legacy:
                stream.synchronous(svc, ref, log)
            else:
                controls.append(run_delivery(stream, svc, ref, log))
            stream.finish(svc, ref)
            log(
                f"month={month} events={2 * rows} delivery_to_close_s={perf_counter() - before:.2f}"
            )
    verify = perf_counter()
    verify_quarter(isolated[0], rows)
    if not legacy:
        verify_links(isolated[0], rows)
        verify_receipts(isolated[0], sum(plan.parts for uid, plan in controls))
    log(
        f"distinct_orders={3 * rows} distinct_events={6 * rows} net_cents={3000 * rows} verify_s={perf_counter() - verify:.2f} total_s={perf_counter() - start:.2f}"
    )
    if not legacy:
        storage(isolated[0], log)
    if not legacy and os.getenv("ATLAS_TEST_COMPARE_VERIFIER") == "1":
        compare_verifier(isolated[0], rows, log)
    for uid, plan in controls:
        compare_index(svc, uid, plan, log)
