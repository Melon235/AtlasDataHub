from datetime import timedelta
from unittest.mock import patch

import pytest

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.memory import InMemoryControlPlaneUnitOfWork
from services.control_plane.schemas.exports import ExportPart, Retention
from services.control_plane.schemas.jobs import Effect, Job
from services.control_plane.services.export_csv import render
from services.control_plane.services.export_retention import purge_expired
from services.control_plane.services.export_work import _query
from services.control_plane.services.jobs import JobService, LeaseLost
from services.mcp_clients.transport import McpProtocolError, McpTimeoutError
from tests.stage13.support import FINANCE, Exports, exports
from tests.unit.test_repositories_uow import audit


def _due(case: Exports, job_id: str) -> None:
    with case.factory() as tx:
        job = tx.records.get(Job, job_id)
        tx.records.save(job.advance(ready_at=tx.records.now() - timedelta(seconds=1)))
        tx.commit()


def _job(case: Exports, ref: str) -> Job:
    key = case.row(ref).job_id
    with case.factory() as tx:
        return tx.records.get(Job, key)


def test_late_checkpoint_cannot_append_after_lease_transfer_or_cancellation() -> None:
    with exports(1001) as case:
        ref = case.submit()
        worker = case.worker()
        jobs = worker.jobs
        assert jobs.relay()
        old = jobs.claim(exports=True)
        assert old
        first, scope = worker._prepare(old)
        result, trace = case.core.portal.call(_query, worker.client, scope)
        page = render(first, scope.edition, result)
        _due(case, old.record_id)
        new = jobs.claim(exports=True)
        assert new and new.fence == old.fence + 1 and old.worker != new.worker
        with pytest.raises(LeaseLost):
            worker._checkpoint(old, first, page, trace)
        assert case.row(ref).parts == 0
        assert case.core.portal.call(worker.process, new).state == "READY"
        assert case.row(ref).parts == 1
        last = jobs.claim(exports=True)
        assert last and last.attempts == 1
        row, scope = worker._prepare(last)
        result, trace = case.core.portal.call(_query, worker.client, scope)
        case.service.cancel(FINANCE, ref, "stop-current-page")
        with pytest.raises(LeaseLost):
            worker._checkpoint(last, row, render(row, scope.edition, result), trace)
        assert case.row(ref).state == "CANCELLED"
        assert _job(case, ref).state == "CANCELLED"
        assert purge_expired(case.factory)
        with case.factory() as tx:
            assert not tx.records.page(ExportPart, {"export_id": ref})
            assert not tx.records.find(Effect, old.record_id)


@pytest.mark.parametrize("committed", [False, True])
def test_checkpoint_crash_before_commit_or_lost_commit_ack_never_duplicates_the_page(
    committed: bool,
) -> None:
    with exports(1001) as case:
        ref = case.submit()
        worker = case.worker()
        assert worker.jobs.relay()
        lease = worker.jobs.claim(exports=True)
        assert lease
        row, scope = worker._prepare(lease)
        result, trace = case.core.portal.call(_query, worker.client, scope)
        page = render(row, scope.edition, result)
        commit = InMemoryControlPlaneUnitOfWork.commit

        def disconnect(tx: InMemoryControlPlaneUnitOfWork) -> None:
            if committed:
                commit(tx)
            raise PersistenceError("checkpoint outcome unknown")

        with (
            patch.object(InMemoryControlPlaneUnitOfWork, "commit", disconnect),
            pytest.raises(PersistenceError, match="unknown"),
        ):
            worker._checkpoint(lease, row, page, trace)
        with case.factory() as tx:
            assert len(tx.records.page(ExportPart, {"export_id": ref})) == int(committed)
            assert not tx.records.find(Effect, lease.record_id)
        after = case.row(ref)
        assert after.rows_written == 1000 * int(committed)
        assert after.last_order_id == 3000 * int(committed)
        if not committed:
            assert after == row and _job(case, ref).state == "RUNNING"
            _due(case, lease.record_id)
        else:
            assert _job(case, ref).state == "READY"
        with pytest.raises(LeaseLost):
            worker._checkpoint(lease, row, page, trace)
        case.drain()
        complete = case.row(ref)
        assert complete.state == "READY" and complete.parts == 2 and complete.rows_written == 1001
        assert complete.gross_cents == 1001 * 1200
        assert case.orders.reads == (4 if committed else 5)
        with case.factory() as tx:
            assert len(tx.records.page(ExportPart, {"export_id": ref})) == 2
            assert tx.records.get(Effect, lease.record_id).result_id == ref
        assert len(worker.jobs.inbox(FINANCE, "sales")) == 1


def test_policy_change_after_remote_read_rolls_back_part_and_records_terminal_decision() -> None:
    with exports(5) as case:
        worker = case.worker()
        ref = case.submit()
        assert worker.jobs.relay()
        lease = worker.jobs.claim(exports=True)
        assert lease
        row, scope = worker._prepare(lease)
        result, trace = case.core.portal.call(_query, worker.client, scope)
        with case.factory() as tx:
            old = tx.rbac_policies.get_by_id("east")
            tx.rbac_policies.upsert(
                old.model_copy(update={"is_active": False}), audit=audit("remove_east")
            )
            tx.commit()
        job = worker._checkpoint(lease, row, render(row, scope.edition, result), trace)
        assert (job.state, job.failure, job.attempts) == ("BLOCKED", "TERMINAL_BLOCK", 1)
        case.drain()
        assert case.orders.reads == 2
        assert case.row(ref).state == "BLOCKED"
        with case.factory() as tx:
            assert not tx.records.page(ExportPart, {"export_id": ref})
            assert not tx.records.find(Effect, job.record_id)
            assert tx.records.get(Retention, ref).state == "PURGED"
            records = tx.audit_traces.list_recent(FINANCE.principal_id)
            assert sum(r.retry_class.value == "TERMINAL_BLOCK" for r in records) == 1


def test_timeout_retries_the_same_cursor_but_protocol_errors_and_exhaustion_stop() -> None:
    with exports(1001) as case:
        ref = case.submit()
        assert case.tick()
        row = case.row(ref)
        worker = case.worker()
        with patch.object(
            worker.client, "execute_governed_sql", side_effect=McpTimeoutError()
        ) as call:
            assert case.core.portal.call(worker.tick)
            assert call.call_count == 1
        assert _job(case, ref).state == "RETRY" and case.row(ref) == row
        _due(case, row.job_id)
        assert case.tick()
        assert case.row(ref).state == "VERIFYING" and _job(case, ref).attempts == 0
        with patch.object(worker.client, "execute_governed_sql", side_effect=McpProtocolError()):
            assert case.core.portal.call(worker.tick)
        assert _job(case, ref).state == "BLOCKED" and case.row(ref).state == "BLOCKED"
        assert not JobService(case.factory).inbox(FINANCE, "sales")
        case.drain()
    with exports(4) as case:
        ref = case.submit()
        worker = case.worker()
        with patch.object(worker.client, "execute_governed_sql", side_effect=McpTimeoutError()):
            for attempt in range(1, 5):
                assert case.core.portal.call(worker.tick)
                job = _job(case, ref)
                assert job.attempts == attempt
                if attempt < 4:
                    assert job.state == "RETRY"
                    _due(case, job.record_id)
        assert _job(case, ref).state == case.row(ref).state == "FAILED"
        assert purge_expired(case.factory) and not case.tick()


def test_abandoned_worker_exhausting_lease_budget_releases_its_reservation() -> None:
    with exports(4) as case:
        ref = case.submit()
        jobs = JobService(case.factory, max_attempts=1)
        assert jobs.relay()
        claimed = jobs.claim(exports=True)
        assert claimed
        _due(case, claimed.record_id)
        assert not jobs.claim(exports=True)
        assert _job(case, ref).failure == "LEASE_EXHAUSTED"
        assert case.row(ref).state == "FAILED"
        assert purge_expired(case.factory)
        with case.factory() as tx:
            assert tx.records.get(Retention, ref).state == "PURGED"
