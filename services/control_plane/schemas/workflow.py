"""Small, immutable business commands and their durable references."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field

from services.control_plane.schemas.contracts import DomainSlug, FrozenContractModel, NonBlankStr
from services.control_plane.schemas.operations import VersionedRecord

BusinessID = Annotated[str, Field(pattern="^[a-f0-9]{64}$")]
CommandKey = Annotated[str, Field(pattern="^[a-zA-Z0-9_-]{8,96}$")]
Reason = Annotated[NonBlankStr, Field(max_length=512)]


class CommandReceipt(VersionedRecord):
    table = "command_receipts"
    actor_key: BusinessID
    action: NonBlankStr
    fingerprint: BusinessID
    entity_id: BusinessID
    entity_version: int = Field(ge=1)
    original_trace: NonBlankStr
    created_at: AwareDatetime


class CommandAttempt(VersionedRecord):
    table = "command_attempts"
    receipt_id: BusinessID


class CommandResult(FrozenContractModel):
    entity_id: BusinessID
    entity_version: int
    trace_id: NonBlankStr
    original_trace: NonBlankStr
    replayed: bool


class RequestAccess(FrozenContractModel):
    policy_id: NonBlankStr = Field(max_length=128)
    reason: Reason
    duration_seconds: int = Field(ge=60, le=604800, strict=True)


class Offer(FrozenContractModel):
    policy_id: NonBlankStr
    domain_id: DomainSlug
    asset_id: NonBlankStr
    compliance_required: bool


AccessAction = Literal["APPROVE", "REJECT", "WITHDRAW", "REVOKE"]


class AccessDecision(FrozenContractModel):
    expected_version: int = Field(ge=1, strict=True)
    action: AccessAction
    reason: Reason


class AccessStep(FrozenContractModel):
    step: NonBlankStr
    action: AccessAction
    actor: NonBlankStr
    at: AwareDatetime
    reason: Reason


class AccessCase(VersionedRecord):
    table = "access_cases"
    json_fields = ("history",)
    tenant: BusinessID
    applicant_key: BusinessID
    applicant: NonBlankStr
    department: NonBlankStr
    domain_id: DomainSlug
    asset_id: NonBlankStr
    policy_id: NonBlankStr
    policy_snapshot: BusinessID
    compliance_required: bool
    reason: Reason
    state: Literal[
        "MANAGER", "OWNER", "COMPLIANCE", "ACTIVE", "REJECTED", "WITHDRAWN", "EXPIRED", "REVOKED"
    ] = "MANAGER"
    submitted_at: AwareDatetime
    expires_at: AwareDatetime
    history: tuple[AccessStep, ...] = Field(default=(), max_length=4)
