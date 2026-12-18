from datetime import timedelta
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import JwtAuthError
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import EntityConflictError, IdempotencyConflictError
from services.control_plane.schemas.jobs import Job, Notice
from services.control_plane.schemas.operations import AccountAuthority
from services.control_plane.schemas.reports import VersionCheck
from services.control_plane.schemas.subscriptions import (
    Alarm,
    ChangeSubscription,
    Delivery,
    Fanout,
    Subscription,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_schedule import SubscriptionScheduler
from services.control_plane.services.subscriptions import SubscriptionService
from services.control_plane.services.transactions import account_key
from tests.stage8.test_access import person
from tests.stage10.fixtures import EMPLOYEE, MONTH, PUBLISHER, scenario, staff
from tests.stage12.support import DAILY, INSTANT, drain, issue, overdue
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import MINTER
from tests.unit.test_repositories_uow import audit, snapshot

WATCHER = staff("watcher")


def test_follow_corrected_report_without_filing_a_dispute_and_ack_from_another_replica() -> None:
    with scenario() as case:
        s = case.service
        report = case.publish()
        user = {"Authorization": issue(s.factory, WATCHER), "Idempotency-Key": "follow-report"}
        other = {"Authorization": issue(s.factory, EMPLOYEE)}

        def replica() -> TestClient:
            return TestClient(
                create_control_plane_app(AUTH, s.factory, shared_sessions=True, report_service=s)
            )

        with replica() as a, replica() as b:
            path = f"/api/v1/reports/{report}/subscriptions"
            assert a.post(path, json=INSTANT.model_dump()).status_code == 401
            assert (
                a.post(
                    path, json={"frequency": "PUBLISHED", "recipient": "another"}, headers=user
                ).status_code
                == 422
            )
            create = a.post(path, json=INSTANT.model_dump(), headers=user)
            assert create.status_code == 200, create.text
            assert b.post(path, json=INSTANT.model_dump(), headers=user).json()["replayed"]
            assert b.post(path, json=DAILY.model_dump(), headers=user).status_code == 409
            sid = create.json()["entity_id"]
            assert b.get("/api/v1/subscriptions?domain=sales", headers=other).json() == []
            assert (
                b.get("/api/v1/subscriptions?domain=sales", headers=user).json()[0]["record_id"]
                == sid
            )
            dispute = case.prepare(report)
            case.accept(dispute)
            assert JobService(s.factory).tick()
            case.release(dispute)
            drain(s.factory)
            inbox = b.get("/api/v1/notices?domain=sales", headers=user).json()
            assert len(inbox) == 1 and inbox[0]["kind"] == "REPORT_DELIVERY"
            assert "amount_cents" not in inbox[0] and "detail" not in inbox[0]
            at = "/api/v1/report-deliveries/" + inbox[0]["record_id"]
            assert b.get(at, headers=other).status_code == 403
            content = a.get(at, headers=user)
            assert content.headers["cache-control"] == "no-store"
            assert content.json()["edition"]["amount_cents"] == 18000
            assert content.json()["edition"]["sequence"] == 2 and content.json()["is_current"]
            assert not content.json()["acknowledged"]
            assert a.post(at + "/ack", headers=user).json()["entity_version"] == 2
            assert b.post(at + "/ack", headers=user).json()["replayed"]
            assert a.get(at, headers=user).json()["acknowledged"]
            action = f"/api/v1/subscriptions/{sid}/changes"
            assert (
                b.post(
                    action, json={"expected_version": 1, "action": "CANCEL"}, headers=user
                ).status_code
                == 200
            )
            assert (
                a.get("/api/v1/subscriptions?domain=sales", headers=user).json()[0]["state"]
                == "CANCELLED"
            )


def test_calendar_catches_up_once_and_late_publication_does_not_move_latest_backwards() -> None:
    with scenario() as case:
        s = case.service
        report = case.publish()
        issue(s.factory, WATCHER)
        sub = SubscriptionService(s.factory)
        ref = sub.create(WATCHER, report, "daily-schedule", DAILY).entity_id
        earlier = MONTH.model_copy(update={"period": "2026-08"})
        case.portal.call(s.publish, PUBLISHER, "publish-late", earlier)
        with pytest.raises(EntityConflictError):
            sub.create(WATCHER, report, "second-schedule", INSTANT)
        overdue(s.factory, ref)
        scheduler = SubscriptionScheduler(s.factory)
        assert scheduler.schedule_one()
        assert not scheduler.schedule_one()
        with s.factory() as tx:
            alarm = tx.records.get(Alarm, ref)
            item = tx.records.get(Delivery, alarm.last_job)
            assert alarm.ready_at > tx.records.now()
            assert alarm.ready_at - item.scheduled_at == timedelta(days=1)
            assert not tx.records.find(Notice, item.record_id)
        drain(s.factory)
        data = sub.open_delivery(WATCHER, item.record_id)
        assert data.month == MONTH
        assert data.edition.report_id == report
        assert len(JobService(s.factory).inbox(WATCHER, "sales")) == 1
        assert sub.mine(WATCHER, "sales")[0].version == 1
        with s.factory() as tx:
            tx.asset_quality_snapshots.append(snapshot("replacement", 10))
            tx.commit()
        case.portal.call(
            s.refresh, PUBLISHER, report, "refresh-data", VersionCheck(expected_version=1)
        )
        old = sub.open_delivery(WATCHER, item.record_id)
        assert not old.is_current and old.edition.sequence == 1


def test_configuration_cas_idempotency_and_old_lease_after_cancel_and_resubscribe() -> None:
    with scenario() as case:
        f = case.service.factory
        report = case.publish()
        issue(f, WATCHER)
        issue(f, EMPLOYEE)
        sub = SubscriptionService(f)
        ref = sub.create(WATCHER, report, "create-daily", DAILY).entity_id
        overdue(f, ref)
        assert SubscriptionScheduler(f).schedule_one()
        jobs = JobService(f)
        assert jobs.relay()
        lease = jobs.claim()
        assert lease
        pause = ChangeSubscription(expected_version=1, action="PAUSE")
        with pytest.raises(AuthorizationDeniedError):
            sub.change(EMPLOYEE, ref, "pause-key", pause)
        result = sub.change(WATCHER, ref, "pause-key", pause)
        assert sub.change(WATCHER, ref, "pause-key", pause).replayed
        assert result.entity_version == 2 and sub.mine(WATCHER, "sales")[0].next_at is None
        with pytest.raises(EntityConflictError):
            sub.change(WATCHER, ref, "stale-key", pause)
        with pytest.raises(IdempotencyConflictError):
            sub.change(
                WATCHER, ref, "pause-key", ChangeSubscription(expected_version=2, action="RESUME")
            )
        sub.change(
            WATCHER, ref, "resume-sub", ChangeSubscription(expected_version=2, action="RESUME")
        )
        sub.change(
            WATCHER,
            ref,
            "move-event",
            ChangeSubscription(expected_version=3, action="RESCHEDULE", schedule=INSTANT),
        )
        sub.change(
            WATCHER, ref, "cancel-sub", ChangeSubscription(expected_version=4, action="CANCEL")
        )
        assert sub.create(WATCHER, report, "subscribe-again", DAILY).entity_version == 6
        from services.control_plane.services.jobs import JobRejected

        with pytest.raises(JobRejected) as stale:
            jobs.complete(lease)
        assert stale.value.code == "STALE_INPUT"
        jobs.fail(lease, stale.value.code)
        drain(f)
        assert jobs.inbox(WATCHER, "sales") == ()
        blocked = jobs.list_jobs(WATCHER, "sales", "BLOCKED")
        assert len(blocked) == 1 and blocked[0].failure == "STALE_INPUT"
        assert sub.mine(WATCHER, "sales")[0].state == "ACTIVE"


def test_authority_logout_revoke_and_changed_grants() -> None:
    with scenario() as case:
        f = case.service.factory
        report = case.publish()
        sessions = SharedSessions(f, lambda: MINTER)
        auth = issue(f, WATCHER)
        other = issue(f, WATCHER)
        admin = issue(f, staff("supervisor", "platform-admin"))
        sub = SubscriptionService(f)
        ref = sub.create(WATCHER, report, "watch-daily", DAILY).entity_id
        with f() as tx:
            profile = tx.records.get(AccountAuthority, account_key(WATCHER))
            assert profile.version == 1 and auth[7:] not in profile.model_dump_json()
        sessions.logout(auth)
        overdue(f, ref)
        drain(f)
        jobs = JobService(f)
        assert len(jobs.inbox(WATCHER, "sales")) == 1
        changed = staff("watcher", "manager:east")
        new = issue(f, changed)
        with pytest.raises(JwtAuthError):
            sessions.require(other)
        assert sub.mine(changed, "sales")[0].state == "SUSPENDED"
        with pytest.raises(AuthorizationDeniedError):
            sub.open_delivery(changed, jobs.inbox(WATCHER, "sales")[0].record_id)
        sub.change(
            changed, ref, "reconfirm", ChangeSubscription(expected_version=1, action="RESUME")
        )
        with pytest.raises(AuthorizationDeniedError):
            sub.open_delivery(changed, jobs.inbox(changed, "sales")[0].record_id)
        sessions.logout(new)
        sessions.revoke(admin, WATCHER.principal_id)
        overdue(f, ref)
        drain(f)
        with f() as tx:
            assert not tx.records.get(AccountAuthority, account_key(changed)).enabled
            assert tx.records.get(Subscription, ref).state == "SUSPENDED"
            assert tx.records.get(Alarm, ref).state == "STOPPED"


def test_terminal_policy_change_stops_timer_and_is_audited_once() -> None:
    with scenario() as case:
        f = case.service.factory
        report = case.publish()
        issue(f, WATCHER)
        sub = SubscriptionService(f)
        ref = sub.create(WATCHER, report, "watch-here", DAILY).entity_id
        overdue(f, ref)
        assert SubscriptionScheduler(f).schedule_one()
        with f() as tx:
            old = tx.rbac_policies.get_by_id("east")
            tx.rbac_policies.upsert(
                old.model_copy(update={"is_active": False}), audit=audit("cancel_east")
            )
            tx.commit()
        drain(f)
        jobs = JobService(f)
        assert not jobs.inbox(WATCHER, "sales")
        failed = jobs.list_jobs(WATCHER, "sales", "BLOCKED")
        assert (
            len(failed) == 1 and failed[0].attempts == 1 and failed[0].failure == "TERMINAL_BLOCK"
        )
        with f() as tx:
            records = tx.audit_traces.list_recent(WATCHER.principal_id)
            assert sum(r.retry_class.value == "TERMINAL_BLOCK" for r in records) == 1
            assert tx.records.get(Subscription, ref).state == "SUSPENDED"
        with pytest.raises(AuthorizationDeniedError):
            sub.create(WATCHER, report, "watch-here", DAILY)


def test_delayed_fanout_skips_late_joiners_and_rolls_back_the_entire_page() -> None:
    with scenario() as case:
        f = case.service.factory
        report = case.publish()
        sub = SubscriptionService(f)
        issue(f, WATCHER)
        sub.create(WATCHER, report, "next-publish", INSTANT)
        with f() as tx:
            tx.asset_quality_snapshots.append(snapshot("s2", 10))
            tx.commit()
        case.portal.call(
            case.service.refresh, PUBLISHER, report, "refresh-key", VersionCheck(expected_version=1)
        )
        issue(f, EMPLOYEE)
        sub.create(EMPLOYEE, report, "after-it", INSTANT)
        scheduler = SubscriptionScheduler(f)
        from datetime import datetime

        from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
        from services.control_plane.schemas.reports import Edition
        from services.control_plane.services.report_schedule import _queue

        def fail_after_write(
            tx: ControlPlaneUnitOfWork, sub: Subscription, edition: Edition, at: datetime, slot: str
        ) -> None:
            _queue(tx, sub, edition, at, slot)
            raise RuntimeError("stop after enqueue")

        with patch(
            "services.control_plane.services.report_schedule._queue", side_effect=fail_after_write
        ):
            with pytest.raises(RuntimeError, match="stop after enqueue"):
                scheduler.fan_out()
        with f() as tx:
            assert not tx.records.page(Job, {"kind": "REPORT_DELIVERY"})
            assert tx.records.page(Fanout, {"state": "WAITING"})[0].cursor == ""
        drain(f)
        jobs = JobService(f)
        assert not jobs.inbox(EMPLOYEE, "sales")
        (notice,) = jobs.inbox(WATCHER, "sales")
        assert sub.open_delivery(WATCHER, notice.record_id).edition.source.batch_id == "s2"


def test_authorization_boundaries_for_series_and_delivery() -> None:
    with scenario() as case:
        f = case.service.factory
        report = case.publish()
        sub = SubscriptionService(f)
        for p in (
            person("outside", "east-reader", company="different"),
            person("west", "west-reader"),
            person("nobody"),
        ):
            issue(f, p)
            with pytest.raises(AuthorizationDeniedError):
                sub.create(p, report, "create-denied", INSTANT)
        issue(f, WATCHER)
        ref = sub.create(WATCHER, report, "create-yes", DAILY).entity_id
        overdue(f, ref)
        drain(f)
        (notice,) = JobService(f).inbox(WATCHER, "sales")
        sub.acknowledge(WATCHER, notice.record_id, "ack-delivery")
        with f() as tx:
            old = tx.rbac_policies.get_by_id("east")
            tx.rbac_policies.upsert(
                old.model_copy(update={"is_active": False}), audit=audit("remove_east")
            )
            tx.commit()
        with pytest.raises(AuthorizationDeniedError):
            sub.open_delivery(WATCHER, notice.record_id)
        with pytest.raises(AuthorizationDeniedError):
            sub.acknowledge(WATCHER, notice.record_id, "ack-delivery")


def test_new_period_follows_the_same_series_and_old_edition_cannot_replace_it() -> None:
    with scenario() as case:
        f = case.service.factory
        sub = SubscriptionService(f)
        issue(f, WATCHER)
        prior = case.portal.call(
            case.service.publish,
            PUBLISHER,
            "prior-month",
            MONTH.model_copy(update={"period": "2026-08"}),
        ).entity_id
        sub.create(WATCHER, prior, "watch-series", INSTANT)
        current = case.publish()
        # A new batch supersedes the current month before the first page runs.
        with f() as tx:
            tx.asset_quality_snapshots.append(snapshot("new_sales_batch", 10))
            tx.commit()
        case.portal.call(
            case.service.refresh,
            PUBLISHER,
            current,
            "refresh-new",
            VersionCheck(expected_version=1),
        )
        drain(f)
        jobs = JobService(f)
        (notice,) = jobs.inbox(WATCHER, "sales")
        delivery = sub.open_delivery(WATCHER, notice.record_id)
        assert delivery.month == MONTH and delivery.edition.report_id == current
        assert delivery.edition.sequence == 2
        (stale,) = jobs.list_jobs(WATCHER, "sales", "BLOCKED")
        assert stale.failure == "STALE_INPUT" and stale.attempts == 1
        assert sub.mine(WATCHER, "sales")[0].state == "ACTIVE"


def test_next_calendar_window_supersedes_unclaimed_previous_delivery() -> None:
    from datetime import UTC, datetime

    from services.control_plane.repositories.records import MemoryRecords

    with scenario() as case:
        f = case.service.factory
        report = case.publish()
        issue(f, WATCHER)
        sub = SubscriptionService(f)
        scheduler = SubscriptionScheduler(f)
        day = datetime(2027, 1, 1, tzinfo=UTC)
        with patch.object(MemoryRecords, "now", return_value=day):
            sub.create(WATCHER, report, "each-day", DAILY)
            assert not scheduler.schedule_one()
        with patch.object(MemoryRecords, "now", return_value=day + timedelta(days=1)):
            assert scheduler.schedule_one()
        with patch.object(MemoryRecords, "now", return_value=day + timedelta(days=5)):
            assert scheduler.schedule_one()
            drain(f)
            (notice,) = JobService(f).inbox(WATCHER, "sales")
            assert sub.open_delivery(WATCHER, notice.record_id).scheduled_at == day + timedelta(
                days=5
            )
            with f() as tx:
                assert len(tx.records.page(Job, {"kind": "REPORT_DELIVERY"})) == 2
