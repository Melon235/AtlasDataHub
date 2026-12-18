"""Authorized byte ranges. A database connection is never held while waiting for a reader."""

import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass

from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.exports import Export
from services.control_plane.schemas.jobs import Effect, Job
from services.control_plane.schemas.operations import AccountSessions
from services.control_plane.services.capacity import Capacity
from services.control_plane.services.export_files import ExportCipher, FileIntegrityError
from services.control_plane.services.export_policy import check_owner, revalidate
from services.control_plane.services.report_sources import guarded
from services.control_plane.services.transactions import Factory, account_key, audit

VerifySession = Callable[[Tx], None]


class RangeError(Exception):
    def __init__(self, total: int) -> None:
        self.total = total


class ExportGone(Exception):
    pass


@dataclass(frozen=True)
class Download:
    ref: str
    sha256: str
    total: int
    start: int
    end: int
    partial: bool


def byte_range(total: int, raw: str) -> tuple[int, int]:
    match = re.fullmatch(r"bytes=([0-9]{0,18})-([0-9]{0,18})", raw)
    if not match or not (match[1] or match[2]):
        raise RangeError(total)
    if match[1]:
        start = int(match[1])
        end = min(int(match[2]), total - 1) if match[2] else total - 1
    else:
        start = max(0, total - int(match[2]))
        end = total - 1
    if start > end:
        raise RangeError(total)
    return start, end


def _available(tx: Tx, p: Principal, ref: str, verify: VerifySession) -> Export:
    # Hold only for one block. Logout and each read share a serial order.
    tx.records.shared(AccountSessions, account_key(p))
    verify(tx)
    row = tx.records.shared(Export, ref)
    check_owner(p, row)
    if row.expires_at <= tx.records.now() or row.state in ("CANCELLED", "EXPIRED"):
        raise ExportGone
    if row.state != "READY":
        raise EntityConflictError
    job = tx.records.get(Job, row.job_id)
    effect = tx.records.get(Effect, row.job_id)
    if (
        job.kind != "REPORT_EXPORT"
        or job.state != "SUCCEEDED"
        or job.owner != row.owner
        or job.tenant != row.tenant
        or job.subject != row.record_id
        or job.result_id != row.record_id
        or job.domain_id != row.domain_id
        or job.fence != effect.fence
        or effect.result_id != row.record_id
    ):
        raise FileIntegrityError("Invalid completion receipt")
    return row


class DownloadService:
    def __init__(self, factory: Factory, cipher: Callable[[], ExportCipher]) -> None:
        self.factory = factory
        self.cipher = cipher
        self.capacity = Capacity(4)

    def prepare(
        self,
        p: Principal,
        ref: str,
        verify: VerifySession,
        *,
        requested: str | None = None,
        if_range: str | None = None,
    ) -> Download:
        def read(tx: Tx) -> Download:
            row = _available(tx, p, ref, verify)
            scope = revalidate(tx, row, p)
            partial = requested is not None and (
                if_range is None or if_range == '"' + row.sha256 + '"'
            )
            start, end = (
                byte_range(row.size_bytes, requested)
                if partial and requested is not None
                else (0, row.size_bytes - 1)
            )
            # Check the selected part before committing successful response headers.
            self.cipher().open(row, tx.records.part_for_byte(ref, start))
            audit(tx, p, "report_download_start", (row.domain_id,))
            scope.confirm(tx)
            verify(tx)
            if row.expires_at <= tx.records.now():
                raise ExportGone
            return Download(ref, row.sha256, row.size_bytes, start, end, partial)

        with self.capacity.admit():
            return guarded(self.factory, read)

    def stream(self, p: Principal, plan: Download, verify: VerifySession) -> Iterator[bytes]:
        def chunk(tx: Tx) -> bytes:
            row = _available(tx, p, plan.ref, verify)
            if row.sha256 != plan.sha256 or row.size_bytes != plan.total:
                raise FileIntegrityError("File revision changed")
            scope = revalidate(tx, row, p)
            part = tx.records.part_for_byte(plan.ref, offset)
            if part.byte_start > offset or (offset != plan.start and part.byte_start != offset):
                raise FileIntegrityError("Invalid byte range")
            payload = self.cipher().open(row, part)
            data = payload[offset - part.byte_start : plan.end - part.byte_start + 1]
            if not data:
                raise FileIntegrityError("Empty part")
            scope.confirm(tx)
            verify(tx)
            if row.expires_at <= tx.records.now():
                raise ExportGone
            return data

        offset = plan.start
        while offset <= plan.end:
            with self.capacity.admit():
                block = guarded(self.factory, chunk)
            offset += len(block)
            yield block
