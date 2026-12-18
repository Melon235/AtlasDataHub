"""Durable, revision-bound exports of reconciled monthly order details."""

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.contracts import DomainSlug, FrozenContractModel
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.workflow import BusinessID

MAX_ROWS = 1_000_000
MAX_BYTES = 96 * 1024 * 1024
PAGE_SIZE = 1000
PART_LIMIT = 128 * 1024

Purpose = Literal["RECONCILIATION", "MONTH_CLOSE", "INTERNAL_AUDIT"]
ExportState = Literal[
    "QUEUED", "WRITING", "VERIFYING", "READY", "CANCELLED", "EXPIRED", "BLOCKED", "FAILED"
]


class RequestExport(FrozenContractModel):
    purpose: Purpose


class Export(VersionedRecord):
    table = "report_exports"
    tenant: BusinessID
    owner: BusinessID
    domain_id: DomainSlug
    report_id: BusinessID
    edition_id: BusinessID
    job_id: BusinessID
    purpose: Purpose
    authority_version: int = Field(ge=1)
    epoch: int = Field(ge=1)
    policy_digest: BusinessID
    dedup: str = Field(pattern="^([0-9a-f]{64})?$")
    key_id: BusinessID
    state: ExportState = "QUEUED"
    created_at: AwareDatetime
    expires_at: AwareDatetime
    total_rows: int = Field(ge=1, le=MAX_ROWS)
    rows_written: int = Field(default=0, ge=0, le=MAX_ROWS)
    size_bytes: int = Field(default=0, ge=0, le=MAX_BYTES)
    parts: int = Field(default=0, ge=0, le=MAX_ROWS // PAGE_SIZE)
    last_order_id: int = Field(default=0, ge=0, le=2**63 - 1)
    gross_cents: int = Field(default=0, ge=0, le=10**16)
    refund_cents: int = Field(default=0, ge=0, le=10**16)
    sha256: str = Field(default="", pattern="^([0-9a-f]{64})?$")

    @model_validator(mode="after")
    def coherent(self) -> Self:
        if self.created_at >= self.expires_at or self.rows_written > self.total_rows:
            raise ValueError("Invalid export progress")
        if (self.state in ("QUEUED", "WRITING", "VERIFYING", "READY")) != bool(self.dedup):
            raise ValueError("Invalid active export identity")
        if (self.rows_written == 0) != (self.last_order_id == 0) or (self.rows_written == 0) != (
            self.size_bytes == 0
        ):
            raise ValueError("Cursor, bytes and row count must advance together")
        if self.state == "QUEUED" and self.rows_written:
            raise ValueError("Queued file has no committed parts")
        if self.state == "WRITING" and (
            not 0 < self.rows_written < self.total_rows or self.rows_written % PAGE_SIZE
        ):
            raise ValueError("Incomplete non-final page")
        if (self.state == "READY") != bool(self.sha256):
            raise ValueError("Only a verified file has a download digest")
        if self.state in ("VERIFYING", "READY") and (
            not self.parts or self.rows_written != self.total_rows
        ):
            raise ValueError("File is incomplete")
        if self.parts != (self.rows_written + PAGE_SIZE - 1) // PAGE_SIZE:
            raise ValueError("Part count does not agree with row count")
        return self


class ExportPart(VersionedRecord):
    table = "export_parts"
    export_id: BusinessID
    ordinal: int = Field(ge=0, lt=MAX_ROWS // PAGE_SIZE)
    byte_start: int = Field(ge=0, lt=MAX_BYTES)
    length: int = Field(gt=0, le=PART_LIMIT)
    row_count: int = Field(gt=0, le=PAGE_SIZE)
    sql_trace: str = Field(pattern="^[0-9a-f]{32}$")
    ciphertext: str = Field(min_length=40, max_length=175000, repr=False)


class Retention(VersionedRecord):
    table = "export_retention"
    owner: BusinessID
    tenant: BusinessID
    state: Literal["HELD", "PURGED"] = "HELD"
    ready_at: AwareDatetime


class ExportView(FrozenContractModel):
    record_id: BusinessID
    version: int
    report_id: BusinessID
    edition_id: BusinessID
    job_id: BusinessID
    state: ExportState
    purpose: Purpose
    total_rows: int
    rows_written: int
    size_bytes: int
    sha256: str
    created_at: AwareDatetime
    expires_at: AwareDatetime
