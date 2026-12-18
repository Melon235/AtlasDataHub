"""PostgreSQL transaction and application concurrency tests."""

import pytest

from services.control_plane.database import control_uow
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.stage8.test_access import OWNER, READER, act, approve, race, setup_access, submit_many
from tests.unit.test_repositories_uow import asset, domain

pytestmark = pytest.mark.integration


def test_postgres_receipts_and_compare_and_set(isolated: tuple[str, str]) -> None:
    with control_uow() as tx:
        tx.domains.create(domain())
        tx.data_assets.create(asset())
        tx.commit()
    s = setup_access(control_uow)
    race(s, submit_many(s))
    ref = approve(s)
    act(s, ref, OWNER, 3, "REVOKE")
    assert s.get(READER, ref).state == "REVOKED"


def test_postgres_event_relay_and_reclaimed_lease(isolated: tuple[str, str]) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor

    from services.control_plane.schemas.jobs import Effect
    from services.control_plane.services.jobs import JobService, LeaseLost
    from tests.stage9.test_jobs import ADMIN, compete, submit

    with control_uow() as tx:
        tx.domains.create(domain())
        tx.data_assets.create(asset())
        tx.commit()
    jobs, ref = submit(control_uow)
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sum(pool.map(lambda _: jobs.relay(), range(8))) == 1
    first = compete(jobs, 20)
    expiring = JobService(control_uow, lease_seconds=0.12)
    expiring.renew(first)
    time.sleep(0.16)
    second = jobs.claim()
    assert second and second.fence > first.fence
    with pytest.raises(LeaseLost):
        jobs.complete(first)
    assert jobs.complete(second).state == "SUCCEEDED"
    assert jobs.get(ADMIN, ref).result_id == "s1"
    with control_uow() as tx:
        assert tx.records.get(Effect, ref).fence == second.fence
    assert not JobService(control_uow).tick()


def test_worker_command_runs_without_api_process(isolated: tuple[str, str]) -> None:
    import subprocess
    import sys

    from services.control_plane.schemas.jobs import CheckQuality
    from services.control_plane.services.jobs import JobService
    from tests.stage9.test_jobs import ADMIN
    from tests.unit.test_repositories_uow import snapshot

    with control_uow() as tx:
        tx.domains.create(domain())
        tx.data_assets.create(asset())
        tx.asset_quality_snapshots.append(snapshot())
        tx.commit()
    jobs = JobService(control_uow)
    ref = jobs.check_quality(
        ADMIN, "external-job", CheckQuality(asset_id="orders", maximum_null_rate=0.10)
    ).entity_id
    for _ in range(2):
        subprocess.run(
            [sys.executable, "-m", "services.control_plane.worker", "--once"],
            check=True,
            timeout=30,
        )
    assert jobs.get(ADMIN, ref).attempts == 1
    report = jobs.quality_result(ADMIN, ref)
    assert (
        report.result == "FLAGGED"
        and report.snapshot_id == "s1"
        and report.findings == ("NULL_RATE",)
    )
