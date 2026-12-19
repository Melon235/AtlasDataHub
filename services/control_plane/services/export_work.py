"""One bounded Data MCP read outside the transaction, then a fenced checkpoint or activation."""

import asyncio
import hashlib
from uuid import uuid4

from services.control_plane.repositories.errors import EntityNotFoundError, MissingDomainEpochError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import RetryClass
from services.control_plane.schemas.exports import Export, ExportPart
from services.control_plane.schemas.jobs import Job
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ReportBlocked,
    ScopeValidationError,
)
from services.control_plane.services.export_csv import Page, render
from services.control_plane.services.export_files import ExportCipher, FileIntegrityError, part_id
from services.control_plane.services.export_policy import ExportScope, revalidate
from services.control_plane.services.export_retention import purge_expired
from services.control_plane.services.jobs import (
    Continuation,
    JobRejected,
    JobService,
    _current,
    _notify,
)
from services.control_plane.services.report_sources import StaleReport
from services.control_plane.services.transactions import Factory, atomic, audit, identity
from services.data_mcp.executor import WarehouseQueryResult
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import (
    McpAuthenticationError,
    McpClientError,
    McpSecurityViolationError,
    McpTimeoutError,
    McpTransportError,
)


async def _query(client: DataMcpClient, scope: ExportScope) -> tuple[WarehouseQueryResult, str]:
    trace = uuid4().hex
    response = await client.execute_governed_sql(
        scope.grant.principal,
        trace,
        sql=scope.query,
        requested_domains=(scope.report.domain_id,),
        bypass_cache=True,
    )
    decision = response.decision
    if decision and decision.retry_class == RetryClass.TERMINAL_BLOCK:
        raise JobRejected("TERMINAL_BLOCK")
    if response.status == "DENIED":
        raise JobRejected("PERMISSION_CHANGED")
    if response.status != "OK" or not decision or not response.result:
        raise JobRejected("TRANSIENT")
    if (
        decision.policy_digest != scope.grant.policy_digest
        or decision.applied_limit != scope.limit
        or response.trace_id != trace
        or response.mcp_session_id != "mcp_" + trace
        or response.cache_status != "BYPASSED"
    ):
        raise JobRejected("STALE_INPUT")
    return response.result, trace


def _load(tx: Tx, job: Job, cipher: ExportCipher) -> tuple[Export, ExportScope]:
    if job.kind != "REPORT_EXPORT":
        raise JobRejected("INVALID_RESULT")
    row = tx.records.get(Export, job.subject)
    if (
        row.job_id != job.record_id
        or row.owner != job.owner
        or row.tenant != job.tenant
        or row.domain_id != job.domain_id
        or row.state not in ("QUEUED", "WRITING", "VERIFYING")
        or row.expires_at <= tx.records.now()
        or row.key_id != cipher.key_id
    ):
        raise JobRejected("STALE_INPUT")
    return row, revalidate(tx, row)


class ExportWorker:
    def __init__(
        self,
        factory: Factory,
        client: DataMcpClient,
        cipher: ExportCipher,
        *,
        lease_seconds: float = 30,
    ) -> None:
        self.factory = factory
        self.client = client
        self.cipher = cipher
        self.jobs = JobService(factory, lease_seconds=lease_seconds, export_only=True)

    def _prepare(self, lease: Job) -> tuple[Export, ExportScope]:
        def prepare(tx: Tx) -> tuple[Export, ExportScope]:
            row, scope = _load(tx, _current(tx, lease), self.cipher)
            scope.confirm(tx)
            return row, scope

        return atomic(self.factory, prepare)

    def _verify(self, lease: Job, row: Export) -> str:
        # A separate streaming pass permits a fresh process to compute the standard
        # whole-file digest without persisting implementation-specific hash state.
        digest = hashlib.sha256()
        offset = count = 0
        for number in range(row.parts):
            if number % 16 == 0:
                self.jobs.renew(lease)
            with self.factory() as tx:
                tx.set_read_only()
                _current(tx, lease)
                part = tx.records.get(ExportPart, part_id(row.record_id, number))
            if part.byte_start != offset or part.ordinal != number:
                raise FileIntegrityError("Noncontiguous export")
            digest.update(self.cipher.open(row, part))
            offset += part.length
            count += part.row_count
        if count != row.total_rows or offset != row.size_bytes:
            raise FileIntegrityError("Incomplete export")
        return digest.hexdigest()

    def _checkpoint(self, lease: Job, initial: Export, page: Page, trace: str) -> Job:
        part = self.cipher.seal(initial, page.data, page.count, trace)

        def checkpoint(tx: Tx, job: Job) -> Continuation:
            row, scope = _load(tx, job, self.cipher)
            if row != initial or row.state == "VERIFYING":
                raise JobRejected("STALE_INPUT")
            count = row.rows_written + page.count
            updated = row.advance(
                rows_written=count,
                parts=row.parts + 1,
                last_order_id=page.last_id,
                gross_cents=row.gross_cents + page.gross,
                refund_cents=row.refund_cents + page.refund,
                size_bytes=row.size_bytes + part.length,
                state="VERIFYING" if count == row.total_rows else "WRITING",
            )
            tx.records.add(part)
            tx.records.save(updated)
            scope.confirm(tx)
            if row.expires_at <= tx.records.now():
                raise JobRejected("STALE_INPUT")
            return Continuation.NEXT_PAGE

        return self.jobs.complete(lease, checkpoint)

    def _publish(self, lease: Job, initial: Export, digest: str) -> Job:
        def publish(tx: Tx, job: Job) -> str:
            row, scope = _load(tx, job, self.cipher)
            totals = scope.edition.totals
            if (
                row != initial
                or row.state != "VERIFYING"
                or (row.gross_cents, row.refund_cents, row.rows_written)
                != (totals.gross, totals.refund, totals.orders)
            ):
                raise JobRejected("INVALID_RESULT")
            tx.records.save(row.advance(state="READY", sha256=digest))
            _notify(tx, job)
            audit(
                tx,
                scope.grant.principal,
                "report_export_ready",
                (row.domain_id,),
                trace=identity("export-ready", row.record_id),
            )
            scope.confirm(tx)
            if row.expires_at <= tx.records.now():
                raise JobRejected("STALE_INPUT")
            return row.record_id

        return self.jobs.complete(lease, publish)

    async def process(self, lease: Job) -> Job:
        if lease.kind != "REPORT_EXPORT":
            raise JobRejected("INVALID_RESULT")
        try:
            row, scope = await asyncio.to_thread(self._prepare, lease)
            result, trace = await _query(self.client, scope)
            if row.state == "VERIFYING":
                # Confirm that the ordered range has actually ended, including
                # the exact-multiple-of-page-size case.
                if (
                    result.row_count
                    or result.truncated_by_bytes
                    or result.columns != ("order_id", "amount", "refund_amount")
                ):
                    raise JobRejected("INVALID_RESULT")
                digest = await asyncio.to_thread(self._verify, lease, row)
                return await asyncio.to_thread(self._publish, lease, row, digest)
            page = render(row, scope.edition, result)
            return await asyncio.to_thread(self._checkpoint, lease, row, page, trace)
        except ReportBlocked as exc:
            return await asyncio.to_thread(
                self.jobs.fail, lease, "TERMINAL_BLOCK", decision=exc.record
            )
        except JobRejected as exc:
            return await asyncio.to_thread(self.jobs.fail, lease, exc.code)
        except (
            McpAuthenticationError,
            McpSecurityViolationError,
            AuthorizationDeniedError,
            MissingDomainEpochError,
        ):
            return await asyncio.to_thread(self.jobs.fail, lease, "PERMISSION_CHANGED")
        except (StaleReport, ScopeValidationError, EntityNotFoundError):
            return await asyncio.to_thread(self.jobs.fail, lease, "STALE_INPUT")
        except (McpTransportError, McpTimeoutError):
            return await asyncio.to_thread(self.jobs.fail, lease, "TRANSIENT")
        except (McpClientError, FileIntegrityError):
            return await asyncio.to_thread(self.jobs.fail, lease, "INVALID_RESULT")

    async def tick(self) -> bool:
        cleaned = await asyncio.to_thread(purge_expired, self.factory)
        dispatched = await asyncio.to_thread(self.jobs.relay)
        lease = await asyncio.to_thread(self.jobs.claim, exports=True)
        if not lease:
            return cleaned or dispatched
        await self.process(lease)
        return True
