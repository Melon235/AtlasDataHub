"""Governed publication of a verified warehouse generation."""

import hashlib
import json
import re
import time
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from typing import Literal, Protocol, Self, TypeVar
from uuid import uuid4

from pydantic import AwareDatetime, Field, ValidationError, field_validator, model_validator

from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityNotFoundError,
    IdempotencyConflictError,
)
from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AuditTraceRecord,
    DataAssetSpec,
    DomainSlug,
    FrozenContractModel,
    MaskingStrategy,
    McpTraceCorrelation,
    NonBlankStr,
    Principal,
    QualityStatus,
    StrictFloat,
)
from services.control_plane.schemas.physical_names import collision_key
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ConcurrencyRetryPolicy,
    ScopeValidationError,
    WriteResult,
    _full_jitter,
    compute_request_fingerprint,
)

SHADOW_SWAP_ROLES = frozenset({"admin", "data_steward", "pipeline_worker"})
_ACTION = "shadow_table_swap"
_DEFAULT_RETRY = ConcurrencyRetryPolicy()
T = TypeVar("T")
GateCode = Literal[
    "MASKING_NOT_VERIFIED",
    "QUALITY_STATUS_NOT_PASS",
    "EMPTY_STAGING_TABLE",
    "NULL_RATE_EXCEEDED",
    "FRESHNESS_LAG_EXCEEDED",
    "SENSITIVE_COLUMN_UNMASKED",
    "PHYSICAL_TABLE_COLLISION",
    "INVALID_SHADOW_TABLE_NAME",
]
SwapCode = Literal[
    "STAGING_TABLE_MISSING", "SWAP_LOCK_TIMEOUT", "SWAP_EXECUTION_FAILED", "COMPENSATION_REQUIRED"
]


class QualityGateFailedError(Exception):
    def __init__(self, reason_code: GateCode) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


class ShadowSwapError(Exception):
    def __init__(self, reason_code: SwapCode) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


def table_parts(value: object, schema: str) -> tuple[str, str]:
    if isinstance(value, str):
        prefix, sep, name = value.partition(".")
        if (
            sep
            and prefix == schema
            and re.fullmatch("[a-z_][a-z_0-9]{0,62}", name)
            and not name.startswith("pg_")
        ):
            return prefix, name
    raise QualityGateFailedError("INVALID_SHADOW_TABLE_NAME")


class ShadowSwapQualityThresholds(FrozenContractModel):
    min_row_count: int = Field(default=1, ge=0, strict=True)
    max_null_rate: StrictFloat = Field(default=0.05, ge=0, le=1)
    max_freshness_lag_seconds: int = Field(default=3600, ge=0, strict=True)
    require_masking_verified: Literal[True] = True
    allowed_quality_statuses: tuple[QualityStatus, ...] = (QualityStatus.PASS,)

    @field_validator("allowed_quality_statuses")
    @classmethod
    def _allowed(cls, statuses: tuple[QualityStatus, ...]) -> tuple[QualityStatus, ...]:
        if not statuses or any(s not in (QualityStatus.PASS, QualityStatus.WARN) for s in statuses):
            raise ValueError("INVALID_QUALITY_THRESHOLDS")
        return statuses


class ShadowSwapRequest(FrozenContractModel):
    domain_id: DomainSlug
    asset_id: NonBlankStr
    binding_id: NonBlankStr
    staging_table: NonBlankStr
    target_derived_table: NonBlankStr
    raw_source_ref: NonBlankStr | None = None
    knowledge_document_id: NonBlankStr | None = None
    knowledge_revision_id: NonBlankStr | None = None
    quality_snapshot: AssetQualitySnapshot
    thresholds: ShadowSwapQualityThresholds = Field(default_factory=ShadowSwapQualityThresholds)

    @field_validator("staging_table", mode="before")
    @classmethod
    def _staging(cls, value: object) -> str:
        return ".".join(table_parts(value, "staging_derived"))

    @field_validator("target_derived_table", mode="before")
    @classmethod
    def _target(cls, value: object) -> str:
        return ".".join(table_parts(value, "derived"))

    @model_validator(mode="after")
    def _ownership(self) -> Self:
        if (self.asset_id, self.domain_id) != (
            self.quality_snapshot.asset_id,
            self.quality_snapshot.domain_id,
        ):
            raise ValueError("INVALID_SNAPSHOT_SCOPE")
        return self


class ShadowSwapReceipt(FrozenContractModel):
    swap_token: NonBlankStr
    staging_table: NonBlankStr
    target_derived_table: NonBlankStr
    retired_table: NonBlankStr | None = None
    swapped_at: AwareDatetime


class ShadowSwapResult(ShadowSwapReceipt):
    domain_id: DomainSlug
    asset_id: NonBlankStr
    binding: AssetBindingSpec
    quality_snapshot: AssetQualitySnapshot
    previous_domain_epoch: int = Field(ge=1)
    new_domain_epoch: int = Field(ge=2)

    @model_validator(mode="after")
    def _epoch_step(self) -> Self:
        if self.new_domain_epoch != self.previous_domain_epoch + 1:
            raise ValueError("INVALID_SWAP_EPOCH")
        return self


def staging_quality_seal(asset: DataAssetSpec, request: ShadowSwapRequest) -> str:
    """Table-owner attestation for a sealed materialization; never accept it from HTTP."""
    evidence = [
        request.staging_table,
        request.target_derived_table,
        request.binding_id,
        asset.asset_id,
        asset.domain_id,
        asset.classification.value,
        [c.model_dump(mode="json") for c in asset.schema_columns],
        request.quality_snapshot.model_dump(mode="json"),
    ]
    canonical = json.dumps(evidence, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return "atlasdh:staged:" + hashlib.sha256(canonical.encode()).hexdigest()


class WarehouseSwapOperations(Protocol):
    def atomic_swap(
        self,
        *,
        staging_table: str,
        target_derived_table: str,
        swap_token: str,
        quality_seal: str | None = None,
    ) -> ShadowSwapReceipt: ...
    def rollback_swap(self, receipt: ShadowSwapReceipt) -> None: ...


class WarehouseShadowSwapper(WarehouseSwapOperations, Protocol):
    def serialized(
        self, *, staging_table: str, target_derived_table: str, trace_id: str
    ) -> AbstractContextManager[WarehouseSwapOperations]: ...


def evaluate_shadow_swap_quality_gate(asset: DataAssetSpec, request: ShadowSwapRequest) -> None:
    q, limits = request.quality_snapshot, request.thresholds
    if q.masking_verified is not True:
        raise QualityGateFailedError("MASKING_NOT_VERIFIED")
    if q.quality_status not in limits.allowed_quality_statuses:
        raise QualityGateFailedError("QUALITY_STATUS_NOT_PASS")
    if q.row_count < max(1, limits.min_row_count):
        raise QualityGateFailedError("EMPTY_STAGING_TABLE")
    if q.null_rate > limits.max_null_rate:
        raise QualityGateFailedError("NULL_RATE_EXCEEDED")
    if q.freshness_lag_seconds > limits.max_freshness_lag_seconds:
        raise QualityGateFailedError("FRESHNESS_LAG_EXCEEDED")
    if any(
        c.is_sensitive and c.masking_strategy == MaskingStrategy.NONE for c in asset.schema_columns
    ):
        raise QualityGateFailedError("SENSITIVE_COLUMN_UNMASKED")


def _authorize(
    u: ControlPlaneUnitOfWork, p: Principal, domain: str, asset_id: str, binding_id: str
) -> DataAssetSpec:
    try:
        p.resolve_effective_domains((domain,))
        active = u.domains.get_by_id(domain).is_active
        asset = u.data_assets.get_by_id(asset_id)
    except (ValueError, EntityNotFoundError):
        raise AuthorizationDeniedError() from None
    level = p.clearance.cap_at(None)
    if (
        not active
        or not asset.is_active
        or asset.domain_id != domain
        or not level.allows(asset.classification)
        or any(not level.allows(c.classification) for c in asset.schema_columns)
    ):
        raise AuthorizationDeniedError()
    try:
        binding = u.asset_bindings.get_by_id(binding_id)
    except EntityNotFoundError:
        return asset
    if (binding.domain_id, binding.asset_id) != (domain, asset_id):
        raise AuthorizationDeniedError()
    return asset


def _audit(
    p: Principal, trace: McpTraceCorrelation, domain: str, action: str, code: str
) -> AuditTraceRecord:
    return AuditTraceRecord(
        trace_id=trace.correlation_id,
        mcp_session_id=trace.mcp_session_id,
        principal_id=p.principal_id,
        requested_domains=(domain,),
        effective_domains=(domain,),
        action=action,
        status_code=code,
        created_at=datetime.now(UTC),
        web_invoked=False,
    )


class ShadowSwapService:
    def __init__(
        self,
        uow_factory: Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]],
        swapper: WarehouseShadowSwapper,
        retry_policy: ConcurrencyRetryPolicy = _DEFAULT_RETRY,
        *,
        sleep_fn: Callable[[float], None] = time.sleep,
        jitter_fn: Callable[[float], float] = _full_jitter,
    ) -> None:
        self._factory, self._swapper = uow_factory, swapper
        self._policy, self._sleep, self._jitter = retry_policy, sleep_fn, jitter_fn

    def _retry(self, operation: Callable[[], T]) -> T:
        delay = min(self._policy.base_delay_seconds, self._policy.max_delay_seconds)
        for attempt in range(1, self._policy.max_attempts + 1):
            try:
                return operation()
            except ConcurrentWriteConflictError:
                if attempt == self._policy.max_attempts:
                    raise
            self._sleep(max(0, min(delay, self._jitter(delay))))
            delay = min(2 * delay, self._policy.max_delay_seconds)
        raise AssertionError("Invalid retry policy")

    def execute_swap(
        self,
        principal: Principal,
        request: ShadowSwapRequest | Mapping[str, object],
        trace_id: str | None = None,
    ) -> WriteResult[ShadowSwapResult]:
        if SHADOW_SWAP_ROLES.isdisjoint(principal.roles):
            raise AuthorizationDeniedError()
        try:
            trace = McpTraceCorrelation.from_trace_id(uuid4().hex if trace_id is None else trace_id)
        except ValueError:
            raise ScopeValidationError() from None
        # An envelope allows malformed table names to be audited before DTO construction.
        payload = request.model_dump() if isinstance(request, ShadowSwapRequest) else request
        domain, asset_id, binding_id = (
            payload.get("domain_id"),
            payload.get("asset_id"),
            payload.get("binding_id"),
        )
        if (
            not isinstance(domain, str)
            or not isinstance(asset_id, str)
            or not isinstance(binding_id, str)
        ):
            raise ScopeValidationError()
        try:
            principal.resolve_effective_domains((domain,))
        except ValueError:
            raise AuthorizationDeniedError() from None
        try:
            table_parts(payload.get("staging_table"), "staging_derived")
            table_parts(payload.get("target_derived_table"), "derived")
            try:
                req = ShadowSwapRequest.model_validate(payload)
            except ValidationError:
                raise ScopeValidationError() from None
            return self._execute(principal, req, trace)
        except QualityGateFailedError as exc:
            blocked = _audit(principal, trace, domain, "shadow_table_swap_blocked", exc.reason_code)

            def log_block() -> None:
                with self._factory() as u:
                    _authorize(u, principal, domain, asset_id, binding_id)
                    if u.audit_traces.get_idempotency_record(trace.correlation_id) is not None:
                        raise IdempotencyConflictError()
                    u.audit_traces.append(blocked)
                    u.commit()

            self._retry(log_block)
            raise

    def _execute(
        self, p: Principal, r: ShadowSwapRequest, trace: McpTraceCorrelation
    ) -> WriteResult[ShadowSwapResult]:
        tid = trace.correlation_id
        fingerprint = compute_request_fingerprint(
            p.principal_id, _ACTION, r.asset_id, r.model_dump_json()
        )
        binding = AssetBindingSpec(
            binding_id=r.binding_id,
            asset_id=r.asset_id,
            domain_id=r.domain_id,
            derived_warehouse_table=r.target_derived_table,
            masking_pushed_down=True,
            raw_source_ref=r.raw_source_ref,
            knowledge_document_id=r.knowledge_document_id,
            knowledge_revision_id=r.knowledge_revision_id,
        )

        seal: str | None = None

        def check(u: ControlPlaneUnitOfWork) -> WriteResult[ShadowSwapResult] | None:
            nonlocal seal
            entry = u.audit_traces.get_idempotency_record(tid)
            if entry and (entry.principal_id, entry.action, entry.request_fingerprint) != (
                p.principal_id,
                _ACTION,
                fingerprint,
            ):
                raise IdempotencyConflictError()
            asset = _authorize(u, p, r.domain_id, r.asset_id, r.binding_id)
            u.domains.get_domain_epochs((r.domain_id,))
            if entry:
                try:
                    stored = ShadowSwapResult.model_validate(entry.response_entity)
                except ValidationError:
                    raise IdempotencyConflictError() from None
                if (
                    stored.binding,
                    stored.quality_snapshot,
                    stored.domain_id,
                    stored.asset_id,
                    stored.staging_table,
                    stored.target_derived_table,
                ) != (
                    binding,
                    r.quality_snapshot,
                    r.domain_id,
                    r.asset_id,
                    r.staging_table,
                    r.target_derived_table,
                ):
                    raise IdempotencyConflictError()
                return WriteResult(entity=stored, trace_id=tid, idempotent_replay=True)
            key = collision_key(r.target_derived_table)
            candidates = u.asset_bindings.find_by_derived_tables(
                (key, key.removeprefix("derived."))
            )
            if any(b.binding_id != r.binding_id for b in candidates):
                raise QualityGateFailedError("PHYSICAL_TABLE_COLLISION")
            evaluate_shadow_swap_quality_gate(asset, r)
            current_seal = staging_quality_seal(asset, r)
            if seal is not None and seal != current_seal:
                raise QualityGateFailedError("MASKING_NOT_VERIFIED")
            seal = current_seal
            return None

        def preflight() -> WriteResult[ShadowSwapResult] | None:
            with self._factory() as u:
                u.set_read_only()
                return check(u)

        replay = self._retry(preflight)
        if replay:
            return replay
        with self._swapper.serialized(
            staging_table=r.staging_table, target_derived_table=r.target_derived_table, trace_id=tid
        ) as warehouse:
            replay = self._retry(preflight)
            if replay:
                return replay
            if seal is None:
                raise QualityGateFailedError("MASKING_NOT_VERIFIED")
            token = uuid4().hex
            receipt = warehouse.atomic_swap(
                staging_table=r.staging_table,
                target_derived_table=r.target_derived_table,
                swap_token=token,
                quality_seal=seal,
            )
            if (receipt.swap_token, receipt.staging_table, receipt.target_derived_table) != (
                token,
                r.staging_table,
                r.target_derived_table,
            ):
                raise ShadowSwapError("COMPENSATION_REQUIRED")
            commit_started = False

            def publish() -> WriteResult[ShadowSwapResult]:
                nonlocal commit_started
                with self._factory() as u:
                    existing = check(u)
                    if existing:
                        return existing
                    epoch = u.domains.get_domain_epochs((r.domain_id,))[r.domain_id]
                    result = ShadowSwapResult(
                        **receipt.model_dump(),
                        domain_id=r.domain_id,
                        asset_id=r.asset_id,
                        binding=binding,
                        quality_snapshot=r.quality_snapshot,
                        previous_domain_epoch=epoch,
                        new_domain_epoch=epoch + 1,
                    )
                    u.asset_quality_snapshots.append(r.quality_snapshot, concurrent_insert=True)
                    audit = _audit(p, trace, r.domain_id, _ACTION, "OK")
                    u.asset_bindings.publish_shadow_binding(
                        binding,
                        audit=audit,
                        idempotency=IdempotencyRecord(
                            trace_id=tid,
                            principal_id=p.principal_id,
                            action=_ACTION,
                            request_fingerprint=fingerprint,
                            response_entity=result.model_dump(mode="json"),
                        ),
                    )
                    if (
                        u.domains.get_domain_epochs((r.domain_id,))[r.domain_id]
                        != result.new_domain_epoch
                    ):
                        raise ShadowSwapError("SWAP_EXECUTION_FAILED")
                    commit_started = True
                    try:
                        u.commit()
                    except ConcurrentWriteConflictError:
                        commit_started = False
                        raise
                    return WriteResult(entity=result, trace_id=tid)

            try:
                answer = self._retry(publish)
            except BaseException:
                if commit_started:
                    # A lost COMMIT acknowledgement is not proof of rollback.
                    def resolve_commit() -> IdempotencyRecord | None:
                        with self._factory() as fresh:
                            # Wait for the original epoch writer before interpreting an
                            # absent audit. SERIALIZABLE can require a fresh snapshot.
                            fresh.domains.lock_epoch_for_recovery(r.domain_id)
                            return fresh.audit_traces.get_idempotency_record(tid)

                    try:
                        committed = self._retry(resolve_commit)
                    except Exception:
                        raise ShadowSwapError("COMPENSATION_REQUIRED") from None
                    if (
                        committed
                        and committed.response_entity.get("swap_token") == receipt.swap_token
                    ):
                        verified = self._retry(preflight)
                        if verified is None:
                            raise ShadowSwapError("COMPENSATION_REQUIRED") from None
                        return WriteResult(entity=verified.entity, trace_id=tid)
                self._compensate(warehouse, receipt)
                raise
            if answer.entity.swap_token != receipt.swap_token:
                self._compensate(warehouse, receipt)
            return answer

    @staticmethod
    def _compensate(warehouse: WarehouseSwapOperations, receipt: ShadowSwapReceipt) -> None:
        try:
            warehouse.rollback_swap(receipt)
        except Exception:
            raise ShadowSwapError("COMPENSATION_REQUIRED") from None
