"""A controllable database clock exposes crash/reclaim and expiry boundaries without sleeps."""

from datetime import timedelta
from unittest.mock import patch

import pytest

from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.schemas.jobs import CheckQuality, Effect, Job, Outbox
from services.control_plane.services.jobs import JobService, LeaseLost
from services.control_plane.services.transactions import Factory
from tests.stage8.test_access import READER, approve, person, setup_access
from tests.unit.test_data_mcp_concurrency import Harness
from tests.unit.test_repositories_uow import snapshot

ADMIN = person("steward", "data_steward", "platform-admin")


def submit(factory: Factory, *, with_snapshot: bool = True) -> tuple[JobService, str]:
    if with_snapshot:
        with factory() as tx:
            tx.asset_quality_snapshots.append(snapshot())
            tx.commit()
    service = JobService(factory)
    body = CheckQuality(asset_id="orders")
    result = service.check_quality(ADMIN, "quality_001", body)
    assert service.check_quality(ADMIN, "quality_001", body).replayed
    return service, result.entity_id


def test_crash_after_dispatch_and_stale_lease() -> None:
    h = Harness()
    s, ref = submit(h.uow)
    assert s.get(ADMIN, ref).state == "PENDING"
    assert s.list_jobs(ADMIN, "sales", "PENDING")[0].record_id == ref
    assert not s.list_jobs(READER, "sales", "PENDING")
    assert s.relay() and not s.relay()
    restarted = JobService(h.uow)
    first = restarted.claim()
    assert first and first.fence == 1
    heartbeat = restarted.renew(first)
    with patch.object(MemoryRecords, "now", return_value=heartbeat.ready_at + timedelta(seconds=1)):
        second = s.claim()
        assert second and second.fence == 2
        with pytest.raises(LeaseLost):
            s.complete(first)
        with pytest.raises(LeaseLost):
            s.renew(first)
        assert s.complete(second).result_id == "s1"
        with pytest.raises(LeaseLost):
            s.complete(second)
    with h.uow() as tx:
        assert tx.records.get(Effect, ref).fence == 2
        assert tx.records.get(Outbox, ref).state == "SENT"
        assert tx.records.get(Job, ref).state == "SUCCEEDED"
    assert s.claim() is None


def test_expiration_events_and_recipient_deduplication() -> None:
    h = Harness()
    access = setup_access(h.uow)
    ref = approve(access)
    jobs = JobService(h.uow)
    for _ in range(6):
        jobs.tick()
    assert len(jobs.inbox(READER, "sales")) == 2
    assert not jobs.inbox(person("reader", company="other"), "sales")
    now = access.get(READER, ref).expires_at
    with patch.object(MemoryRecords, "now", return_value=now):
        for _ in range(6):
            jobs.tick()
        notices = jobs.inbox(READER, "sales")
        assert len({n.subject_version for n in notices}) == len(notices) == 3
        assert {n.subject for n in notices} == {ref}
        assert access.get(READER, ref).state == "EXPIRED"


def compete(service: JobService, capacity: int = 20) -> Job:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    gate = Barrier(capacity, timeout=10)

    def once(_: int) -> Job | None:
        gate.wait()
        return service.claim()

    with ThreadPoolExecutor(max_workers=capacity) as pool:
        rows = [x for x in pool.map(once, range(capacity)) if x is not None]
    assert len(rows) == 1 and rows[0].attempts == 1
    return rows[0]


def test_exactly_one_claim_and_resumed_owner_fenced_by_cancellation() -> None:
    from services.control_plane.schemas.jobs import ControlJob
    from services.control_plane.services.errors import AuthorizationDeniedError

    s, ref = submit(Harness().uow)
    assert s.relay()
    first = compete(s)
    with pytest.raises(AuthorizationDeniedError):
        s.get(READER, ref)
    assert "worker" not in s.get(ADMIN, ref).model_dump()
    body = ControlJob(expected_version=first.version, action="CANCEL", reason="Changed scope")
    s.control(ADMIN, ref, "cancel-job", body)
    assert s.control(ADMIN, ref, "cancel-job", body).replayed
    with pytest.raises(LeaseLost):
        s.complete(first)
    assert s.get(ADMIN, ref).state == "CANCELLED"


def test_delay_backoff_dead_letter_redrive_and_unknown_quarantine() -> None:
    from services.control_plane.schemas.jobs import ControlJob

    s, ref = submit(Harness().uow, with_snapshot=False)
    s.max_attempts = 2
    assert s.tick()
    retry = s.get(ADMIN, ref)
    assert retry.state == "RETRY" and retry.failure == "NO_QUALITY_SNAPSHOT" and s.claim() is None
    with patch.object(MemoryRecords, "now", return_value=retry.ready_at):
        assert s.tick()
        failed = s.get(ADMIN, ref)
        assert failed.state == "FAILED" and failed.attempts == 2
        s.control(
            ADMIN,
            ref,
            "new-attempt",
            ControlJob(expected_version=failed.version, action="REDRIVE", reason="Catalog rebuilt"),
        )
        job = s.claim()
        assert job and job.fence == 3 and job.attempts == 1
        unknown = s.fail(job, "UNKNOWN_OUTCOME")
        assert unknown.state == "UNKNOWN" and s.claim() is None
        s.control(
            ADMIN,
            ref,
            "recover-1",
            ControlJob(
                expected_version=unknown.version,
                action="RECONCILE",
                reason="Inspect committed result",
            ),
        )
        next_job = s.claim()
        assert next_job and next_job.fence == 4
        with s.factory() as tx:
            tx.asset_quality_snapshots.append(snapshot())
            tx.commit()
        assert s.complete(next_job).state == "SUCCEEDED"


def test_terminal_block_never_retries_and_cannot_be_redriven() -> None:
    from services.control_plane.repositories.errors import EntityConflictError
    from services.control_plane.schemas.jobs import ControlJob

    s, ref = submit(Harness().uow)
    s.relay()
    lease = s.claim()
    assert lease
    blocked = s.fail(lease, "TERMINAL_BLOCK")
    assert blocked.state == "BLOCKED" and blocked.attempts == 1 and s.claim() is None
    with pytest.raises(EntityConflictError):
        s.control(
            ADMIN,
            ref,
            "no-retry",
            ControlJob(expected_version=blocked.version, action="REDRIVE", reason="Retry"),
        )


def test_a_crash_while_writing_the_effect_rolls_back_the_business_result() -> None:
    from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
    from services.control_plane.schemas.jobs import Notice
    from services.control_plane.services.jobs import _notify

    s, ref = submit(Harness().uow)
    s.relay()
    lease = s.claim()
    assert lease

    def crash(tx: ControlPlaneUnitOfWork, row: Job) -> str:
        _notify(tx, row)
        raise ConnectionError("lost")

    with pytest.raises(ConnectionError):
        s.complete(lease, crash)
    with s.factory() as tx:
        assert tx.records.find(Notice, ref) is None and tx.records.find(Effect, ref) is None
    assert s.get(ADMIN, ref).state == "RUNNING"
    with patch.object(MemoryRecords, "now", return_value=lease.ready_at):
        next_job = s.claim()
        assert next_job
        assert s.complete(next_job).state == "SUCCEEDED"
    assert not s.tick()


def test_cancellation_before_outbox_delivery_cannot_resurrect_a_job() -> None:
    from services.control_plane.schemas.jobs import ControlJob

    s, ref = submit(Harness().uow)
    s.control(
        ADMIN,
        ref,
        "cancel-soon",
        ControlJob(expected_version=1, action="CANCEL", reason="Unneeded"),
    )
    assert s.relay() and not s.relay() and s.claim() is None
    assert s.get(ADMIN, ref).state == "CANCELLED"


def test_shared_job_api_returns_auditable_quality_outcome() -> None:
    import secrets

    from fastapi.testclient import TestClient

    from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
    from services.control_plane.auth.sessions import SharedSessions
    from services.control_plane.main import create_control_plane_app

    h = Harness()
    s, _ = submit(h.uow)
    assert s.tick()
    config = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    sessions = SharedSessions(h.uow, lambda: JwtAuthService(config))
    headers = {
        "Authorization": "Bearer " + sessions.issue(ADMIN).access_token,
        "Idempotency-Key": "ui-verify",
    }
    with TestClient(create_control_plane_app(config, h.uow, shared_sessions=True)) as api:
        endpoint = "/api/v1/jobs/"
        resp = api.post(
            endpoint + "quality-checks",
            json={"asset_id": "orders", "minimum_rows": 100},
            headers=headers,
        )
        assert resp.status_code == 202
        ref = resp.json()["entity_id"]
        assert api.get(endpoint + ref + "/quality", headers=headers).status_code == 409
        assert s.tick()
        assert api.get(endpoint + ref, headers=headers).json()["state"] == "SUCCEEDED"
        detail = api.get(endpoint + ref + "/quality", headers=headers)
        assert detail.json()["result"] == "FLAGGED" and detail.json()["findings"] == ["ROW_COUNT"]
        headers["Authorization"] = "Bearer " + sessions.issue(READER).access_token
        assert api.get(endpoint + ref + "/quality", headers=headers).status_code == 403
