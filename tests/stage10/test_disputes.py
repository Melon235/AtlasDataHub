"""The business state, not just a successful HTTP status, is checked after each race."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

import pytest

from services.control_plane.repositories.errors import (
    EntityConflictError,
    EntityNotFoundError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.schemas.reports import Review
from services.control_plane.services.capacity import Capacity, CapacityExceeded
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_sources import StaleReport
from tests.stage8.test_access import person
from tests.stage10.fixtures import (
    CLAIM,
    EMPLOYEE,
    HANDLER,
    INPUT,
    PROPOSE,
    PUBLISHER,
    RELEASE,
    REVIEWER,
    scenario,
    staff,
)
from tests.unit.test_repositories_uow import audit, snapshot


def test_repeated_dispute_only_reuses_own_reference_and_reason_code() -> None:
    with scenario() as demo:
        report = demo.publish()
        service = demo.service
        a = service.dispute(EMPLOYEE, report, 1, "request_a", INPUT)
        replay = service.dispute(EMPLOYEE, report, 1, "request_a", INPUT)
        assert replay.replayed and replay.entity_id == a.entity_id
        with pytest.raises(IdempotencyConflictError):
            service.dispute(
                EMPLOYEE, report, 1, "request_a", INPUT.model_copy(update={"detail": "changed"})
            )
        other = staff("other")
        b = service.dispute(
            other,
            report,
            1,
            "request_a",
            INPUT.model_copy(update={"detail": "second note", "evidence_ref": "second_doc"}),
        )
        assert b.entity_id == a.entity_id
        assert service.mine(EMPLOYEE, a.entity_id).detail == INPUT.detail
        assert service.mine(other, b.entity_id).detail == "second note"
        assert "second note" not in service.ticket(EMPLOYEE, a.entity_id).model_dump_json()
        with pytest.raises(EntityNotFoundError):
            service.mine(REVIEWER, a.entity_id)
        with pytest.raises(AuthorizationDeniedError):
            service.ticket(staff("unrelated"), a.entity_id)
        unknown = INPUT.model_copy(update={"reason_code": "OTHER"})
        c = service.dispute(EMPLOYEE, report, 1, "request_b", unknown)
        d = service.dispute(other, report, 1, "request_b", unknown)
        assert len({c.entity_id, d.entity_id, b.entity_id}) == 3
        assert len(service.queue(HANDLER, report, "OPEN")) == 3


def test_stale_permissions_hide_current_history_and_receipt() -> None:
    with scenario() as demo:
        s = demo.service
        ref = demo.publish()
        sid = s.dispute(EMPLOYEE, ref, 1, "submit-key", INPUT).entity_id
        for p in (
            person("west", "west-reader"),
            person("nobody"),
            person("employee", "east-reader", company="elsewhere"),
        ):
            with pytest.raises(AuthorizationDeniedError):
                s.read(p, ref)
            with pytest.raises(AuthorizationDeniedError):
                s.read(p, ref, 1)
            with pytest.raises(AuthorizationDeniedError):
                s.ticket(p, sid)
        with s.factory() as tx:
            old = tx.rbac_policies.get_by_id("east")
            tx.rbac_policies.upsert(
                old.model_copy(update={"is_active": False}), audit=audit("retire_east")
            )
            tx.commit()
        with pytest.raises(AuthorizationDeniedError):
            s.read(EMPLOYEE, ref, 1)
        with pytest.raises(AuthorizationDeniedError):
            s.dispute(EMPLOYEE, ref, 1, "submit-key", INPUT)
        with s.factory() as tx:
            assert any(
                r.retry_class.value == "TERMINAL_BLOCK"
                for r in tx.audit_traces.list_recent(EMPLOYEE.principal_id)
            )


def test_claimant_submitter_reviewer_and_publisher_are_distinct() -> None:
    with scenario() as demo:
        s = demo.service
        ref = s.dispute(EMPLOYEE, demo.publish(), 1, "private-key", INPUT).entity_id
        with pytest.raises(AuthorizationDeniedError):
            s.handle(staff("employee", "report-handler"), ref, "claim-it", CLAIM)
        s.handle(HANDLER, ref, "claim-it", CLAIM)
        with pytest.raises(AuthorizationDeniedError):
            s.handle(staff("other", "report-handler"), ref, "not-owner", PROPOSE)
        s.handle(HANDLER, ref, "propose-it", PROPOSE)
        for who in (EMPLOYEE, HANDLER):
            with pytest.raises(AuthorizationDeniedError):
                demo.portal.call(s.evidence, staff(who.principal_id, "report-reviewer"), ref)
        demo.accept(ref)
        jobs = JobService(s.factory)
        assert jobs.tick()
        for who in (EMPLOYEE, HANDLER, REVIEWER):
            with pytest.raises(AuthorizationDeniedError):
                demo.portal.call(
                    s.decide,
                    staff(who.principal_id, "report-publisher"),
                    ref,
                    "publish-it",
                    RELEASE,
                )
        assert s.ticket(EMPLOYEE, ref).state == "READY"


def test_opposing_reviews_race_to_one_final_decision() -> None:
    with scenario() as demo:
        s = demo.service
        report = demo.publish()
        ref = demo.prepare(report)
        accept = demo.decision(ref)
        reject = Review(expected_version=3, verdict="REJECT", reason="Prior month")
        ready = Barrier(2, timeout=10)

        def decide(body: Review) -> bool:
            ready.wait()
            try:
                demo.portal.call(
                    s.decide, staff(body.verdict, "report-reviewer"), ref, uuid4().hex, body
                )
                return True
            except EntityConflictError:
                return False

        with ThreadPoolExecutor(2) as pool:
            assert sum(pool.map(decide, (accept, reject))) == 1
        row = s.ticket(EMPLOYEE, ref)
        assert row.state in ("REJECTED", "QUEUED") and row.version == 4
        assert bool(row.job_id) == (row.state == "QUEUED")
        assert s.read(EMPLOYEE, report).sequence == 1


def test_reject_closes_the_active_key_and_creates_one_notice() -> None:
    with scenario() as demo:
        s = demo.service
        report = demo.publish()
        ref = demo.prepare(report)
        reject = Review(expected_version=3, verdict="REJECT", reason="Prior month")
        demo.portal.call(s.decide, REVIEWER, ref, "reject-001", reject)
        assert s.ticket(EMPLOYEE, ref).state == "REJECTED"
        second = s.dispute(EMPLOYEE, report, 1, "another-id", INPUT)
        assert second.entity_id != ref
        jobs = JobService(s.factory)
        assert jobs.tick() and not jobs.tick() and len(jobs.inbox(EMPLOYEE, "sales")) == 1
        assert demo.docs.calls == 0


def test_reviewer_pins_evidence_and_release_rechecks_current_document() -> None:
    with scenario() as demo:
        s = demo.service
        report = demo.publish()
        ref = demo.prepare(report)
        verdict = demo.decision(ref)
        demo.docs.item["content_hash"] = "c" * 64
        with pytest.raises(StaleReport):
            demo.portal.call(s.decide, REVIEWER, ref, "review-key", verdict)
        demo.accept(ref)
        assert JobService(s.factory).tick()
        demo.docs.item["revision_id"] = "r3"
        with pytest.raises(StaleReport):
            demo.release(ref)
        assert s.read(EMPLOYEE, report).sequence == 1
        assert s.ticket(EMPLOYEE, ref).state == "READY"
        demo.docs.item["content"] = "现行公式：SUM(amount)"
        with pytest.raises(StaleReport):
            demo.release(ref)


def test_batch_changes_block_recalculation_and_no_partial_publication() -> None:
    with scenario() as demo:
        report = demo.publish()
        ref = demo.prepare(report)
        demo.accept(ref)
        s = demo.service
        jobs = JobService(s.factory)
        with s.factory() as tx:
            tx.asset_quality_snapshots.append(snapshot("next_batch", 10))
            tx.commit()
        assert jobs.tick()
        row = s.ticket(EMPLOYEE, ref)
        assert row.state == "STALE" and jobs.get(REVIEWER, row.job_id).state == "BLOCKED"
        assert s.read(EMPLOYEE, report).sequence == 1


def test_publication_and_fanout_rollback_together() -> None:
    with scenario() as demo:
        s = demo.service
        report = demo.publish()
        ref = demo.prepare(report)
        demo.accept(ref)
        jobs = JobService(s.factory)
        assert jobs.tick()
        with (
            patch(
                "services.control_plane.services.reports.notify_subscribers",
                side_effect=PersistenceError,
            ),
            pytest.raises(PersistenceError),
        ):
            demo.release(ref)
        assert s.ticket(EMPLOYEE, ref).state == "READY" and not jobs.tick()
        assert s.read(EMPLOYEE, report).sequence == 1
        with pytest.raises(EntityNotFoundError):
            s.read(EMPLOYEE, report, 2)
        demo.release(ref)
        with pytest.raises(StaleReport):
            s.dispute(staff("late"), report, 1, "late-request", INPUT)
        assert s.read(EMPLOYEE, report).sequence == 2


def test_queue_is_bounded_and_releases_after_timeout() -> None:
    capacity = Capacity(1, wait_seconds=0.005, queue_limit=1)
    with capacity.admit():
        with pytest.raises(CapacityExceeded), capacity.admit():
            pytest.fail("excess work entered")
    with capacity.admit():
        assert capacity.active == capacity.peak == capacity.rejected == 1
    assert capacity.active == 0


def test_refresh_does_not_silently_change_approved_basis_or_prior_editions() -> None:
    from services.control_plane.schemas.reports import VersionCheck

    with scenario() as demo:
        s = demo.service
        report = demo.publish()
        ref = demo.prepare(report)
        different = s.dispute(
            staff("other"),
            report,
            1,
            "unclear-case",
            INPUT.model_copy(update={"reason_code": "OTHER"}),
        )
        demo.accept(ref)
        assert JobService(s.factory).tick()
        demo.release(ref)
        assert s.ticket(staff("other"), different.entity_id).state == "STALE"
        with pytest.raises(StaleReport):
            demo.portal.call(
                s.refresh, PUBLISHER, report, "new-batch", VersionCheck(expected_version=2)
            )
        with s.factory() as tx:
            tx.asset_quality_snapshots.append(snapshot("next_batch", 10))
            tx.commit()
        demo.portal.call(
            s.refresh, PUBLISHER, report, "new-batch", VersionCheck(expected_version=2)
        )
        third = s.read(EMPLOYEE, report)
        assert (
            third.basis == "NET" and third.sequence == 3 and third.source.batch_id == "next_batch"
        )
        assert s.read(EMPLOYEE, report, 2).source.batch_id == "s1"
        assert s.read(EMPLOYEE, report, 1).basis == "GROSS"


def test_report_http_by_month_and_private_notes() -> None:
    from fastapi.testclient import TestClient

    from services.control_plane.auth.sessions import SharedSessions
    from services.control_plane.main import create_control_plane_app
    from tests.stage10.fixtures import MONTH
    from tests.unit.test_data_mcp_tools_e2e import AUTH
    from tests.unit.test_dual_mcp_clients import MINTER

    with scenario() as demo:
        s = demo.service
        ref = demo.publish()
        sessions = SharedSessions(s.factory, lambda: MINTER)
        headers = {
            "Authorization": "Bearer " + sessions.issue(EMPLOYEE).access_token,
            "Idempotency-Key": "employee-ask",
        }
        with TestClient(
            create_control_plane_app(AUTH, s.factory, shared_sessions=True, report_service=s)
        ) as api:
            read = api.get("/api/v1/reports", params=MONTH.model_dump(mode="json"), headers=headers)
            assert read.status_code == 200 and read.json()["report_id"] == ref
            assert read.headers["cache-control"] == "no-store"
            start = f"/api/v1/reports/{ref}/versions/1/disputes"
            issue = api.post(start, json=INPUT.model_dump(), headers=headers)
            assert issue.status_code == 200
            ticket = issue.json()["entity_id"]
            response = api.get("/api/v1/disputes/" + ticket + "/mine", headers=headers)
            assert (
                response.status_code == 200
                and response.json()["evidence_ref"] == INPUT.evidence_ref
            )
            sessions.logout(headers["Authorization"])
            assert (
                api.get("/api/v1/reports/" + ref + "/versions/1", headers=headers).status_code
                == 401
            )
