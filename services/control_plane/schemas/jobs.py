"""Relational outbox, durable job, delivery receipt and private inbox contracts."""

from typing import Literal

from pydantic import AwareDatetime, Field

from services.control_plane.schemas.contracts import DomainSlug, FrozenContractModel, NonBlankStr
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.workflow import BusinessID, Reason

JobKind = Literal[
    "ACCESS_CHANGED",
    "ACCESS_EXPIRE",
    "QUALITY_CHECK",
    "REPORT_RECOMPUTE",
    "REPORT_NOTICE",
    "REPORT_DELIVERY",
    "REPORT_EXPORT",
]
Lane = Literal["critical", "notifications", "exports"]
WorkerLane = Literal["all", "critical", "notifications", "exports"]
KINDS: dict[Lane, tuple[JobKind, ...]] = {
    "critical": ("ACCESS_EXPIRE", "QUALITY_CHECK", "REPORT_RECOMPUTE"),
    "notifications": ("ACCESS_CHANGED", "REPORT_NOTICE", "REPORT_DELIVERY"),
    "exports": ("REPORT_EXPORT",),
}


def assigned_lane(kind: JobKind) -> Lane:
    for lane, kinds in KINDS.items():
        if kind in kinds:
            return lane
    raise ValueError("Unroutable job")


JobState = Literal[
    "PENDING", "READY", "RUNNING", "RETRY", "SUCCEEDED", "FAILED", "CANCELLED", "UNKNOWN", "BLOCKED"
]
Failure = Literal[
    "NONE",
    "TRANSIENT",
    "LEASE_EXHAUSTED",
    "STALE_INPUT",
    "TERMINAL_BLOCK",
    "UNKNOWN_OUTCOME",
    "NO_QUALITY_SNAPSHOT",
    "PERMISSION_CHANGED",
    "INVALID_RESULT",
]


class Outbox(VersionedRecord):
    table = "outbox_events"
    lane: Lane
    state: Literal["PENDING", "SENT"] = "PENDING"
    ready_at: AwareDatetime


class Job(VersionedRecord):
    table = "async_jobs"
    tenant: BusinessID
    owner: BusinessID
    domain_id: DomainSlug
    kind: JobKind
    subject: NonBlankStr
    subject_version: int = Field(ge=1)
    state: JobState = "PENDING"
    created_at: AwareDatetime
    ready_at: AwareDatetime
    fence: int = Field(default=0, ge=0)
    attempts: int = Field(default=0, ge=0)
    recoveries: int = Field(default=0, ge=0)
    failure: Failure = "NONE"
    worker: str = Field(default="", repr=False)
    result_id: str = ""


class JobView(FrozenContractModel):
    record_id: BusinessID
    version: int
    kind: JobKind
    subject: NonBlankStr
    subject_version: int
    state: JobState
    attempts: int
    failure: Failure
    created_at: AwareDatetime
    ready_at: AwareDatetime
    result_id: str


class Effect(VersionedRecord):
    table = "job_effects"
    fence: int = Field(ge=1)
    result_id: NonBlankStr
    completed_at: AwareDatetime


class Notice(VersionedRecord):
    table = "inbox_notices"
    owner: BusinessID
    tenant: BusinessID
    domain_id: DomainSlug
    kind: JobKind
    subject: NonBlankStr
    subject_version: int = Field(ge=1)
    created_at: AwareDatetime


class ControlJob(FrozenContractModel):
    expected_version: int = Field(ge=1, strict=True)
    action: Literal["CANCEL", "REDRIVE", "RECONCILE"]
    reason: Reason


class CheckQuality(FrozenContractModel):
    asset_id: NonBlankStr = Field(max_length=128)
    minimum_rows: int = Field(default=1, ge=0, le=10**12, strict=True)
    maximum_null_rate: float = Field(default=1.0, ge=0, le=1, strict=True)
    maximum_lag_seconds: int = Field(default=86400, ge=0, le=31536000, strict=True)


class QualityReview(VersionedRecord):
    table = "quality_reviews"
    json_fields = ("request", "findings")
    request: CheckQuality
    snapshot_id: str = ""
    findings: tuple[str, ...] = ()
    result: Literal["PENDING", "PASS", "FLAGGED"] = "PENDING"
