"""Real PG transitions, rollback and takeover of a frozen terminal audience."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from services.control_plane.database import ControlPool
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.schemas.jobs import Job, Notice, Outbox
from services.control_plane.schemas.reports import DisputeFanout, Review, Submission
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_work import NOTICE_PAGE, dispatch_notices, subscriber_id
from services.control_plane.services.transactions import account_key
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_monthly_reporting import publish_data
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.stage10.fixtures import EMPLOYEE, INPUT, REVIEWER, scenario, staff


@pytest.mark.integration
def test_dispute_delivery(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
) -> None:
    warehouse = publish_data(resource, pipeline, env)
    pools = ControlPool(isolated[0]), ControlPool(isolated[0])
    for pool in pools:
        pool.open()
        request.addfinalizer(pool.close)
    factory = pools[0].uow
    with scenario(factory, warehouse) as case:
        report = case.publish()
        ref = case.prepare(report)
        original = [EMPLOYEE] + [staff(f"user_{i}") for i in range(2 * NOTICE_PAGE)]
        for p in original[1:]:
            assert case.service.dispute(p, report, 1, "same-key", INPUT).entity_id == ref
        # A concurrent submitter either joins before the close, or belongs to another ticket.
        gate = Barrier(2, timeout=10)
        late = staff("last-caller")

        def join() -> str:
            gate.wait()
            return case.service.dispute(late, report, 1, "last-submit", INPUT).entity_id

        with ThreadPoolExecutor(1) as executor:
            future = executor.submit(join)
            gate.wait()
            case.portal.call(
                case.service.decide,
                REVIEWER,
                ref,
                "close-ticket",
                Review(expected_version=3, verdict="REJECT", reason="复核保留原额"),
            )
            if future.result() == ref:
                original.append(late)
        with factory() as tx:
            assert not tx.records.page(Job, {"subject": ref})
            assert dispatch_notices(tx)
            # Exit before COMMIT, simulating a lost scheduler.
        with factory() as tx:
            assert tx.records.get(DisputeFanout, ref).queued == 0
            assert not tx.records.page(Outbox, {"state": "PENDING"})
            assert dispatch_notices(tx)
            tx.commit()
        with pytest.raises(PersistenceError, match="database operation failed"), factory() as tx:
            owner = account_key(staff("too-late"))
            tx.records.add(
                Submission(
                    record_id=subscriber_id(ref, owner),
                    ticket_id=ref,
                    owner=owner,
                    submitted_at=tx.records.now(),
                    detail="closed",
                    evidence_ref="",
                )
            )
        start = Barrier(4, timeout=10)

        def deliver(i: int) -> None:
            service = JobService(pools[i % 2].uow)
            start.wait()
            for _ in range(201):
                if not service.tick():
                    return
            raise AssertionError("Unbounded delivery")

        with ThreadPoolExecutor(4) as workers:
            list(workers.map(deliver, range(4)))
        with factory() as tx:
            done = tx.records.get(DisputeFanout, ref)
            assert done.state == "DONE" and done.version == 4 and done.queued == len(original)
            rows = tx.records.page(Notice, {"subject": ref}, limit=201)
            assert len(rows) == len(original) and {r.owner for r in rows} == {
                account_key(p) for p in original
            }
            assert all(row.subject_version == 4 and row.kind == "REPORT_NOTICE" for row in rows)
            assert not tx.records.page(Outbox, {"state": "PENDING"})
