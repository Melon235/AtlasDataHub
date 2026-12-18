"""Tenant policy, fair dispatch slots and per-call ledger contracts. No prompts or credentials."""

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.contracts import FrozenContractModel, NonBlankStr
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.workflow import BusinessID, Reason


class Limits(FrozenContractModel):
    user_tokens: int = Field(ge=1, le=10**12, strict=True)
    department_tokens: int = Field(ge=1, le=10**13, strict=True)
    user_slots: int = Field(default=1, ge=1, le=16, strict=True)
    department_slots: int = Field(default=3, ge=1, le=64, strict=True)
    tenant_slots: int = Field(default=8, ge=1, le=128, strict=True)
    user_rpm: int = Field(default=20, ge=1, le=10000, strict=True)
    department_rpm: int = Field(default=120, ge=1, le=100000, strict=True)
    max_waiting: int = Field(default=64, ge=0, le=128, strict=True)
    queue_seconds: int = Field(default=3, ge=1, le=30, strict=True)
    enabled: bool = Field(default=True, strict=True)

    @model_validator(mode="after")
    def parent_limits(self) -> Self:
        if (
            not self.user_slots <= self.department_slots <= self.tenant_slots
            or self.user_tokens > self.department_tokens
            or self.user_rpm > self.department_rpm
        ):
            raise ValueError("Invalid quota hierarchy")
        return self


class ChangeLimits(FrozenContractModel):
    expected_version: int = Field(ge=0, strict=True)
    limits: Limits


class QuotaPolicy(VersionedRecord):
    table = "ai_quota_policies"
    json_fields = ("limits",)
    limits: Limits


class QuotaRevision(VersionedRecord):
    table = "ai_quota_revisions"
    json_fields = ("limits",)
    tenant: BusinessID
    policy_version: int = Field(ge=1)
    limits: Limits
    actor: BusinessID
    applied_at: AwareDatetime


class DispatchCounts(FrozenContractModel):
    department: NonBlankStr
    occupied: int
    waiting: int


class DispatchView(FrozenContractModel):
    policy_version: int
    enabled: bool
    occupied: int
    waiting: int
    capacity: int
    max_waiting: int
    departments: tuple[DispatchCounts, ...]


class UsageAccount(VersionedRecord):
    table = "ai_usage_accounts"
    period: NonBlankStr
    level: Literal["USER", "DEPARTMENT"]
    held: int = Field(default=0, ge=0)
    spent: int = Field(default=0, ge=0)
    minute: int = Field(default=0, ge=0)
    calls: int = Field(default=0, ge=0)


class Slot(FrozenContractModel):
    ref: BusinessID
    owner: BusinessID
    department: NonBlankStr


class DispatchQueue(VersionedRecord):
    table = "ai_dispatch_queues"
    json_fields = ("waiting", "running")
    waiting: tuple[Slot, ...] = Field(default=(), max_length=128)
    running: tuple[Slot, ...] = Field(default=(), max_length=128)
    last_department: str = ""


Phase = Literal["PLAN", "ANSWER"]
ChargeState = Literal["WAITING", "RESERVED", "SENT", "SETTLED", "REFUNDED", "UNKNOWN", "REJECTED"]


class Charge(VersionedRecord):
    table = "ai_charges"
    tenant: BusinessID
    department: NonBlankStr
    owner: BusinessID
    request_id: BusinessID
    user_account: BusinessID
    department_account: BusinessID
    phase: Phase
    model: NonBlankStr = Field(max_length=128)
    state: ChargeState
    planned: int = Field(ge=1, le=4194304, strict=True)
    actual: int = Field(default=0, ge=0, le=10**9, strict=True)
    policy_version: int = Field(ge=1)
    reason: str = ""
    created_at: AwareDatetime
    ready_at: AwareDatetime
    updated_at: AwareDatetime
    wait_ms: int = Field(default=0, ge=0)
    provider_ms: int = Field(default=0, ge=0)
    reconciliation: str = Field(default="", repr=False, max_length=512)


class Reconcile(FrozenContractModel):
    expected_version: int = Field(ge=1, strict=True)
    actual: int = Field(ge=0, le=10**9, strict=True)
    reference: Reason


class UsageSummary(FrozenContractModel):
    period: str
    version: int
    user_spent: int
    user_held: int
    user_limit: int
    user_calls: int
    user_rpm: int
    department_spent: int
    department_held: int
    department_limit: int
    department_calls: int
    department_rpm: int
    running: int
    waiting: int
    enabled: bool


class ChargeView(FrozenContractModel):
    record_id: BusinessID
    version: int
    request_id: BusinessID
    phase: Phase
    model: NonBlankStr
    planned: int
    actual: int
    state: ChargeState
    reason: str
    created_at: AwareDatetime
    updated_at: AwareDatetime
    wait_ms: int
    provider_ms: int
    policy_version: int
