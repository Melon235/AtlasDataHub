"""The terminal version and immutable submission ID are the durable recipient boundary."""

from unittest.mock import patch

import pytest

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.schemas.jobs import Job, Notice, Outbox
from services.control_plane.schemas.reports import DisputeFanout, Review
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_work import NOTICE_PAGE, dispatch_notices
from services.control_plane.services.transactions import account_key, atomic
from tests.stage10.fixtures import EMPLOYEE, INPUT, REVIEWER, scenario, staff


def test_page_failure_replays_once_and_another_scheduler_can_finish() -> None:
    with scenario() as case:
        factory = case.service.factory
        report = case.publish()
        ref = case.prepare(report)
        employees = [EMPLOYEE] + [staff(f"group_{i}") for i in range(NOTICE_PAGE)]
        for user in employees[1:]:
            assert case.service.dispute(user, report, 1, "group-key", INPUT).entity_id == ref
        case.accept(ref)
        assert JobService(factory).tick()
        case.release(ref)
        case.release(ref)
        with pytest.raises(PersistenceError), factory() as tx:
            with patch.object(tx.records, "save", side_effect=PersistenceError):
                dispatch_notices(tx)
        with factory() as tx:
            assert tx.records.get(DisputeFanout, ref).queued == 0
            assert not tx.records.page(Job, {"kind": "REPORT_NOTICE"})
            assert not tx.records.page(Outbox, {"state": "PENDING"})
        assert atomic(factory, dispatch_notices)
        with factory() as tx:
            cursor = tx.records.get(DisputeFanout, ref)
            assert cursor.state == "WAITING" and cursor.queued == NOTICE_PAGE
        jobs = JobService(factory)
        assert sum(jobs.tick() for _ in range(len(employees) + 1)) == len(employees)
        with factory() as tx:
            finished = tx.records.get(DisputeFanout, ref)
            assert finished.queued == len(employees) and finished.cursor > cursor.cursor
            assert finished.state == "DONE" and finished.ticket_version == 6
            notices = tx.records.page(Notice, {"subject": ref})
            assert len(notices) == len(employees)
            assert {r.owner for r in notices} == {account_key(p) for p in employees}
            assert all(r.subject_version == 6 and r.kind == "REPORT_NOTICE" for r in notices)


def test_closed_ticket_and_resubmitted_dispute_have_independent_recipients() -> None:
    with scenario() as case:
        report = case.publish()
        ref = case.prepare(report)
        body = Review(expected_version=3, verdict="REJECT", reason="维持原版")
        case.portal.call(case.service.decide, REVIEWER, ref, "close-key", body)
        late = staff("later")
        new_ref = case.service.dispute(late, report, 1, "submit-late", INPUT).entity_id
        assert new_ref != ref
        jobs = JobService(case.service.factory)
        assert jobs.tick() and not jobs.tick()
        assert jobs.inbox(EMPLOYEE, "sales")[0].subject == ref
        assert not jobs.inbox(late, "sales")
