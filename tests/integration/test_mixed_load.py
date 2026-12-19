"""Release-day workload with shared sessions, fixed reports, and governed ad hoc queries."""

import os

import pytest

from benchmarks.business_load import summarize
from services.control_plane.database import control_uow
from services.control_plane.schemas.quota import ChangeLimits, Charge, Limits
from services.control_plane.services.commands import tenant
from services.control_plane.services.quota import QuotaService
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_monthly_reporting import publish_data
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_reporting_scale import expand_catalog
from tests.stage10.fixtures import scenario
from tests.stage11.mixed import WAVES, run_bursts
from tests.stage11.test_quota import ADMIN


@pytest.mark.integration
def test_monthly_mixed_load(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    pytestconfig: pytest.Config,
) -> None:
    warehouse = publish_data(resource, pipeline, env)
    size = int(os.getenv("ATLAS_TEST_REPORT_CATALOG", "1"))
    if size > 1:
        expand_catalog(control_uow, pipeline, 1, size)
    with scenario(control_uow, warehouse) as sales:
        report = sales.publish()
    s = QuotaService(control_uow)
    limits = Limits(
        user_tokens=100000,
        department_tokens=1000000,
        department_slots=3,
        tenant_slots=3,
        queue_seconds=20,
    )
    s.configure(ADMIN, "enable-quota", ChangeLimits(expected_version=0, limits=limits))
    waves = run_bursts(report, pipeline.live)
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    for n, wave in zip(WAVES, waves, strict=True):
        if reporter:
            reporter.write_line(summarize(wave))
        assert len({p.pid for p in wave}) == 2
        observations = [r for p in wave for r in p.observations]
        assert len(observations) == n and all(r.correct for r in observations)
        assert sum(r.kind == "query" for r in observations) == n // 5
        assert sum(p.warehouse_reads for p in wave) == sum(p.model_calls for p in wave) == n // 5
    total = sum(WAVES) // 5
    usage = s.usage(ADMIN)
    assert usage.department_spent == 37 * total and usage.department_held == 0
    with control_uow() as tx:
        rows = tx.records.page(Charge, {"tenant": tenant(ADMIN)})
        assert len(rows) == total and len({row.owner for row in rows}) == total
        assert all(r.state == "SETTLED" and r.phase == "ANSWER" for r in rows)
