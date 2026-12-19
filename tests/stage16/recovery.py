"""An actual process exits between lease commit and delivery. Only a successor may publish."""

import asyncio
import multiprocessing
import os
from dataclasses import dataclass
from multiprocessing.connection import Connection
from time import monotonic

import psycopg
import pytest

from services.control_plane.database import control_uow
from services.control_plane.schemas.exports import Export
from services.control_plane.schemas.jobs import Effect, Job
from services.control_plane.schemas.reports import Review, Ticket
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.exports import ExportService
from services.control_plane.services.jobs import JobService, LeaseLost
from services.control_plane.services.report_work import dispatch_notices
from services.control_plane.services.transactions import Factory
from tests.stage10.fixtures import CLAIM, HANDLER, INPUT, PROPOSE, REVIEWER, Scenario, staff
from tests.stage12.support import issue
from tests.stage13.support import FINANCE, REQUEST
from tests.stage16.replicas import data_client
from tests.stage16.signals import values
from tests.stage16.traffic import Traffic


def _interrupt(pipe: Connection) -> None:
    jobs = JobService(control_uow, lane="notifications", lease_seconds=1.5)
    assert jobs.relay()
    lease = jobs.claim()
    assert lease and lease.kind == "REPORT_NOTICE"
    pipe.send(lease.model_dump(mode="json"))
    pipe.close()
    os._exit(41)


def crash_worker() -> Job:
    ctx = multiprocessing.get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    proc = ctx.Process(target=_interrupt, args=(sender,))
    proc.start()
    sender.close()
    try:
        with receiver:
            assert receiver.poll(45)
            result = Job.model_validate(receiver.recv())
        proc.join(15)
        assert proc.exitcode == 41
        return result
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join(10)


@dataclass(frozen=True, repr=False)
class Background:
    dsn: str
    factory: Factory
    data_url: str
    count: int
    file: str
    cipher: ExportCipher
    first: str
    second: str
    recipients: int

    async def export(self) -> str:
        start = monotonic()
        async with data_client(self.data_url) as data:
            worker = ExportWorker(self.factory, data, self.cipher)
            for _ in range((self.count + 999) // 1000 + 3):
                if not await worker.tick():
                    break
        with self.factory() as tx:
            row = tx.records.get(Export, self.file)
            assert row.state == "READY" and row.rows_written == self.count
            assert row.gross_cents == self.count * 1200 and row.refund_cents == self.count * 200
            assert tx.records.get(Effect, row.job_id).fence >= 1
        return f"export_orders={row.rows_written} export_s={monotonic() - start:.2f}"

    def drain(self) -> None:
        worker = JobService(self.factory, lane="notifications")
        for _ in range(self.recipients + 1):
            if not worker.tick():
                break
        with psycopg.connect(self.dsn) as conn:
            assert (
                conn.execute(
                    "SELECT count(*),count(DISTINCT n.owner),count(e.record_id) "
                    "FROM inbox_notices n JOIN job_effects e USING(record_id) WHERE n.kind='REPORT_NOTICE' AND n.subject=%s",
                    (self.first,),
                ).fetchone()
                == (self.recipients,) * 3
            )

    async def interrupt(self, load: Traffic) -> str:
        before = await load.scrape()
        assert values(before, "atlas_queue_items", lane="notifications", state="outbox") == [
            self.recipients
        ]
        assert values(before, "atlas_queue_items", lane="critical", state="outbox") == [1]
        previous = await asyncio.to_thread(crash_worker)
        at = monotonic()
        priority = JobService(self.factory, lane="critical")
        assert await asyncio.to_thread(priority.tick)
        elapsed = monotonic() - at
        with self.factory() as tx:
            assert tx.records.get(Ticket, self.second).state == "READY"
            pending = previous.ready_at - tx.records.now()
        # Leave the process down long enough for the genuine DB-clock lease to expire.
        await asyncio.sleep(max(0.0, pending.total_seconds()) + 0.10)
        stalled = await load.scrape()
        assert values(stalled, "atlas_queue_items", lane="notifications", state="expired") == [1]
        worker = JobService(self.factory, lane="notifications")
        current = await asyncio.to_thread(worker.claim)
        assert (
            current
            and current.record_id == previous.record_id
            and current.fence == previous.fence + 1
        )
        with pytest.raises(LeaseLost):
            await asyncio.to_thread(worker.complete, previous)
        await asyncio.to_thread(worker.complete, current)
        recovered = monotonic() - at
        await asyncio.to_thread(self.drain)
        after = await load.scrape()
        assert values(after, "atlas_job_lease_recoveries", lane="notifications") == [1]
        assert sum(values(after, "atlas_queue_items", lane="notifications")) == 0
        return f"notices={self.recipients} critical_ms={elapsed * 1000:.2f} takeover_s={recovered:.2f} drained_s={monotonic() - at:.2f}"


def prepare(
    case: Scenario, ref: str, n: int, count: int, dsn: str, url: str, cipher: ExportCipher
) -> Background:
    service = case.service
    f = service.factory
    first = case.prepare(ref)
    for i in range(1, n):
        assert service.dispute(staff(f"notice-{i}"), ref, 1, "same-key", INPUT).entity_id == first
    case.portal.call(
        service.decide,
        REVIEWER,
        first,
        "first-decision",
        Review(expected_version=3, verdict="REJECT", reason="暂按原口径"),
    )
    for _ in range((n + 63) // 64):
        with f() as tx:
            tx.set_queue_claim()
            assert dispatch_notices(tx)
            tx.commit()
    # Queue newer, higher-priority work behind the old delivery backlog.
    second = service.dispute(staff("second-case"), ref, 1, "second-report", INPUT).entity_id
    service.handle(HANDLER, second, "claim-second", CLAIM)
    service.handle(HANDLER, second, "propose-second", PROPOSE)
    case.accept(second)
    issue(f, FINANCE)
    file = (
        ExportService(f, lambda: cipher).request(FINANCE, ref, 1, "load-export", REQUEST).entity_id
    )
    return Background(dsn, f, url, count, file, cipher, first, second, n)
