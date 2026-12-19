"""Versioned monthly sales reports and disputes. Monetary facts are integer CNY cents."""

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ConflictSeverity,
    DomainSlug,
    FrozenContractModel,
    LocalCitationId,
    NonBlankStr,
)
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.workflow import BusinessID, Reason


class Month(FrozenContractModel):
    domain_id: DomainSlug
    region: str = Field(pattern="^[a-z][a-z0-9_-]{0,31}$")
    period: str = Field(pattern="^20[0-9]{2}-(0[1-9]|1[0-2])$")
    metric_code: NonBlankStr = Field(max_length=100)


class Totals(FrozenContractModel):
    gross: int = Field(ge=0, le=10**16, strict=True)
    refund: int = Field(ge=0, le=10**16, strict=True)
    net: int = Field(ge=0, le=10**16, strict=True)
    orders: int = Field(gt=0, strict=True)

    @model_validator(mode="after")
    def balanced(self) -> Self:
        if self.gross - self.refund != self.net:
            raise ValueError("Invalid sales totals")
        return self


class Source(FrozenContractModel):
    asset_id: NonBlankStr
    scope: BusinessID
    batch_id: NonBlankStr
    metric_id: NonBlankStr
    metric_digest: BusinessID
    document_id: NonBlankStr
    revision_id: NonBlankStr
    content_hash: NonBlankStr
    epoch: int = Field(ge=1)


class EvidenceStamp(FrozenContractModel):
    document_id: NonBlankStr
    revision_id: NonBlankStr
    content_hash: NonBlankStr
    chunk_id: NonBlankStr
    citation_id: LocalCitationId
    classification: ClearanceLevel
    conflict: ConflictSeverity
    trace: NonBlankStr


class ReviewEvidence(FrozenContractModel):
    digest: BusinessID
    stamp: EvidenceStamp
    excerpt: NonBlankStr = Field(max_length=512)


class Report(VersionedRecord):
    table = "monthly_reports"
    json_fields = ("month",)
    tenant: BusinessID
    domain_id: DomainSlug
    month: Month
    current_id: BusinessID


class Edition(VersionedRecord):
    table = "report_editions"
    json_fields = ("source", "totals", "proof")
    report_id: BusinessID
    sequence: int = Field(ge=1)
    source: Source
    totals: Totals
    basis: Literal["GROSS", "NET"]
    amount_cents: int = Field(ge=0)
    published_at: AwareDatetime
    published_by: BusinessID
    sql_trace: NonBlankStr
    correction_id: str = ""
    rule_id: str = Field(default="", pattern="^([0-9a-f]{64})?$")
    proof: EvidenceStamp | None = None

    @model_validator(mode="after")
    def coherent(self) -> Self:
        if (
            self.amount_cents != (self.totals.gross if self.basis == "GROSS" else self.totals.net)
            or (self.basis == "NET") != (self.proof is not None)
            or int(bool(self.rule_id)) + int(bool(self.correction_id)) != int(self.basis == "NET")
        ):
            raise ValueError("Unverified report amount")
        return self


class DisputeInput(FrozenContractModel):
    reason_code: Literal["REFUND_NOT_DEDUCTED", "OTHER"]
    detail: Reason = Field(repr=False)
    evidence_ref: str = Field(default="", max_length=96, pattern="^[A-Za-z0-9_-]*$", repr=False)


class Submission(VersionedRecord):
    table = "dispute_submissions"
    ticket_id: BusinessID
    owner: BusinessID
    detail: Reason = Field(repr=False)
    evidence_ref: str = Field(repr=False)
    submitted_at: AwareDatetime


class VersionCheck(FrozenContractModel):
    expected_version: int = Field(ge=1, strict=True)


class Proposal(VersionCheck):
    recommendation: Literal["DEDUCT_REFUND", "KEEP_GROSS"]
    reason: Reason


class Review(VersionCheck):
    verdict: Literal["APPROVE", "REJECT"]
    reason: Reason
    evidence_digest: BusinessID | None = None


class Ticket(VersionedRecord):
    table = "dispute_tickets"
    json_fields = ("proof",)
    tenant: BusinessID
    domain_id: DomainSlug
    report_id: BusinessID
    edition_id: BusinessID
    merge_key: str
    reason_code: Literal["REFUND_NOT_DEDUCTED", "OTHER"]
    state: Literal[
        "OPEN", "WORKING", "REVIEW", "REJECTED", "CONFIRMED", "QUEUED", "READY", "RESOLVED", "STALE"
    ] = "OPEN"
    handler: str = ""
    reviewer: str = ""
    recommendation: str = ""
    proposal_reason: str = ""
    decision_reason: str = ""
    proof: EvidenceStamp | None = None
    job_id: str = ""
    replacement_id: str = ""
    opened_at: AwareDatetime


class DisputeFanout(VersionedRecord):
    """One cursor per immutable terminal ticket. No private evidence in the queue."""

    table = "dispute_fanouts"
    ticket_version: int = Field(ge=2)
    ready_at: AwareDatetime
    state: Literal["WAITING", "DONE"] = "WAITING"
    cursor: str = Field(default="", pattern="^([0-9a-f]{64})?$")
    queued: int = Field(default=0, ge=0)


class Candidate(VersionedRecord):
    table = "report_candidates"
    ticket_id: BusinessID
    edition_id: BusinessID
    amount_cents: int = Field(ge=0)
    computed_at: AwareDatetime


class TicketView(FrozenContractModel):
    record_id: BusinessID
    version: int
    report_id: BusinessID
    edition_id: BusinessID
    state: NonBlankStr
    reason_code: NonBlankStr
    recommendation: str
    proposal_reason: str
    decision_reason: str
    job_id: str
    replacement_id: str
    opened_at: AwareDatetime
