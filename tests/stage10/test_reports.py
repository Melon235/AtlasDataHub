"""Business acceptance for a governed September sales correction."""

from services.control_plane.schemas.reports import Totals
from services.control_plane.services.jobs import JobService
from tests.stage10.fixtures import EMPLOYEE, MONTH, PUBLISHER, RELEASE, MonthlySales, scenario


def test_gross_to_net_requires_worker_and_explicit_publication() -> None:
    warehouse = MonthlySales()
    with scenario(warehouse=warehouse) as demo:
        s = demo.service
        report = demo.publish()
        assert demo.portal.call(s.publish, PUBLISHER, "publish-key", MONTH).replayed
        first = s.read(EMPLOYEE, report)
        assert first.totals == Totals(gross=20000, refund=2000, net=18000, orders=2)
        assert first.amount_cents == 20000 and first.sequence == 1 and first.basis == "GROSS"
        ref = demo.prepare(report)
        demo.accept(ref)
        assert s.ticket(EMPLOYEE, ref).state == "QUEUED" and s.read(EMPLOYEE, report) == first
        jobs = JobService(s.factory)
        assert jobs.tick()
        assert s.ticket(EMPLOYEE, ref).state == "READY" and s.read(EMPLOYEE, report) == first
        demo.release(ref)
        assert demo.portal.call(s.decide, PUBLISHER, ref, "release-key", RELEASE).replayed
        latest = s.read(EMPLOYEE, report)
        assert (
            latest.sequence == 2
            and latest.amount_cents == 18000
            and latest.proof
            and latest.proof.citation_id == "L1"
        )
        assert latest.proof.revision_id == "r2" and latest.source.revision_id == "r1"
        assert s.read(EMPLOYEE, report, 1) == first and s.ticket(EMPLOYEE, ref).state == "RESOLVED"
        assert jobs.tick() and not jobs.tick()
        assert len(jobs.inbox(EMPLOYEE, "sales")) == 1
        assert warehouse.reads == 1 and demo.docs.calls == 3
