"""Principal-scoped control plane governance in one transaction per operation."""

import hashlib
import json
import math
import random
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Generic, TypeVar, cast
from uuid import uuid4

from pydantic import Field, ValidationError

from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityNotFoundError,
    IdempotencyConflictError,
)
from services.control_plane.repositories.errors import (
    PersistenceNotConfiguredError as PersistenceNotConfiguredError,
)
from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork, MutableRepository
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AuditTraceRecord,
    ClearanceLevel,
    DataAssetSpec,
    DomainSpec,
    FrozenContractModel,
    LineageSubgraph,
    McpTraceCorrelation,
    Principal,
    RbacPolicySpec,
    SemanticMetricSpec,
)
from services.control_plane.services.errors import (
    AuthorizationDeniedError as AuthorizationDeniedError,
)
from services.control_plane.services.errors import ScopeValidationError as ScopeValidationError
from services.control_plane.services.lineage_service import (
    LineageDirection,
    LineageGraphService,
    LineageGraphSnapshot,
    LineageImpactReport,
)

GOVERNANCE_WRITE_ROLES = frozenset({"admin", "data_steward"})
Domains = list[str] | tuple[str, ...] | None
T = TypeVar("T")
Catalog = DomainSpec | DataAssetSpec | AssetBindingSpec | SemanticMetricSpec | RbacPolicySpec
C = TypeVar("C", bound=Catalog)


class WriteResult(FrozenContractModel, Generic[T]):
    entity: T
    trace_id: str
    idempotent_replay: bool = Field(default=False, exclude=True)


@dataclass(frozen=True)
class ConcurrencyRetryPolicy:
    max_attempts: int = 4
    base_delay_seconds: float = 0.005
    max_delay_seconds: float = 0.05

    def __post_init__(self) -> None:
        if type(self.max_attempts) is not int or self.max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        if not all(
            math.isfinite(d) and d >= 0 for d in (self.base_delay_seconds, self.max_delay_seconds)
        ):
            raise ValueError("Delays must be finite and nonnegative")


def compute_request_fingerprint(
    principal_id: str, action: str, entity_id: str, canonical_payload_json: str
) -> str:
    data = [principal_id, action, entity_id, json.loads(canonical_payload_json)]
    encoded = json.dumps(
        data, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _full_jitter(ceiling: float) -> float:
    return random.uniform(0, ceiling)


W = TypeVar("W", bound=Catalog | AssetQualitySnapshot)


def _response_entity(item: W, entry: IdempotencyRecord) -> W:
    model = type(item)
    if set(entry.response_entity) != set(model.model_fields):
        raise IdempotencyConflictError
    try:
        stored = cast(W, model.model_validate(entry.response_entity))
    except ValidationError as exc:
        raise IdempotencyConflictError from exc
    exclude = (
        {"created_at", "updated_at", "domain_epoch"} if isinstance(item, DomainSpec) else set()
    )
    if stored.model_dump(exclude=exclude) != item.model_dump(exclude=exclude):
        raise IdempotencyConflictError
    return stored


def _scope(
    principal: Principal, requested: Domains = None, ceiling: ClearanceLevel | None = None
) -> tuple[tuple[str, ...], ClearanceLevel]:
    try:
        return principal.resolve_effective_domains(requested), principal.clearance.cap_at(ceiling)
    except ValueError as exc:
        raise AuthorizationDeniedError from exc


def _visible(lookup: Callable[[], T]) -> T:
    # Unscoped identifiers must give identical responses for hidden and absent rows.
    try:
        return lookup()
    except EntityNotFoundError as exc:
        raise AuthorizationDeniedError from exc


def _asset(
    uow: ControlPlaneUnitOfWork, key: str, domains: tuple[str, ...], ceiling: ClearanceLevel
) -> DataAssetSpec:
    item = _visible(lambda: uow.data_assets.get_by_id(key))
    if item.domain_id not in domains or not ceiling.allows(item.classification):
        raise AuthorizationDeniedError
    return item


def _visible_columns(asset: DataAssetSpec, clearance: ClearanceLevel) -> DataAssetSpec:
    columns = tuple(col for col in asset.schema_columns if clearance.allows(col.classification))
    return asset.model_copy(update={"schema_columns": columns})


def _require_column_clearance(asset: DataAssetSpec, clearance: ClearanceLevel) -> None:
    if any(not clearance.allows(col.classification) for col in asset.schema_columns):
        raise AuthorizationDeniedError


def _limit(limit: int) -> int:
    if not 0 <= limit < 2**63:
        raise ScopeValidationError
    return limit


def _write_trace(principal: Principal, trace_id: str | None) -> McpTraceCorrelation:
    if GOVERNANCE_WRITE_ROLES.isdisjoint(principal.roles):
        raise AuthorizationDeniedError
    return _trace(trace_id)


def _trace(trace_id: str | None) -> McpTraceCorrelation:
    try:
        return McpTraceCorrelation.from_trace_id(uuid4().hex if trace_id is None else trace_id)
    except ValueError as exc:
        raise ScopeValidationError from exc


def _record(
    principal: Principal, action: str, trace: McpTraceCorrelation, domains: tuple[str, ...]
) -> AuditTraceRecord:
    return AuditTraceRecord(
        trace_id=trace.correlation_id,
        mcp_session_id=trace.mcp_session_id,
        principal_id=principal.principal_id,
        action=action,
        requested_domains=domains,
        effective_domains=domains,
        status_code="OK",
        created_at=datetime.now(UTC),
        web_invoked=False,
    )


@contextmanager
def read_lineage_catalog(
    factory: Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]],
    principal: Principal,
    effective_domains: tuple[str, ...],
    *,
    require_policies: bool,
) -> Iterator[tuple[LineageGraphSnapshot, tuple[RbacPolicySpec, ...] | None]]:
    """Load topology and grants in one snapshot. Only its redacted projection may leave the service."""
    with factory() as uow:
        uow.set_read_only()
        uow.domains.get_domain_epochs(effective_domains)
        domains = tuple(uow.domains.list_domains(active_only=False))
        all_domains = tuple(d.domain_id for d in domains)
        highest = ClearanceLevel.RESTRICTED
        snapshot = LineageGraphSnapshot(
            domains=domains,
            assets=tuple(uow.data_assets.list_by_scope(all_domains, highest, active_only=False)),
            bindings=tuple(uow.asset_bindings.list_by_domains(all_domains)),
            metrics=tuple(
                uow.semantic_metrics.list_by_scope(all_domains, highest, active_only=False)
            ),
        )
        policies = None
        if require_policies:
            active = tuple(
                d.domain_id for d in domains if d.is_active and d.domain_id in effective_domains
            )
            matches = (
                principal.principal_id,
                *principal.roles,
                *(f"role:{role}" for role in principal.roles),
            )
            policies = (
                tuple(uow.rbac_policies.list_for_principals(matches, active)) if active else ()
            )
        yield snapshot, policies


class ControlPlaneGovernanceService:
    def __init__(
        self,
        uow_factory: Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]],
        *,
        lineage_service: LineageGraphService | None = None,
        retry_policy: ConcurrencyRetryPolicy = ConcurrencyRetryPolicy(),
        sleep_fn: Callable[[float], None] = time.sleep,
        jitter_fn: Callable[[float], float] = _full_jitter,
    ) -> None:
        self._retry_policy = retry_policy
        self._sleep = sleep_fn
        self._jitter = jitter_fn
        self._factory = uow_factory
        self._lineage = lineage_service if lineage_service is not None else LineageGraphService()

    @contextmanager
    def _read(
        self, principal: Principal, domains: Domains = None, ceiling: ClearanceLevel | None = None
    ) -> Iterator[tuple[ControlPlaneUnitOfWork, tuple[str, ...], ClearanceLevel]]:
        scope, level = _scope(principal, domains, ceiling)
        with self._factory() as uow:
            uow.domains.get_domain_epochs(scope)
            yield uow, scope, level

    def get_asset_lineage(
        self,
        principal: Principal,
        asset_id: str,
        *,
        trace_id: str | None = None,
        direction: LineageDirection = LineageDirection.BOTH,
        max_depth: int = 3,
        requested_domains: Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
    ) -> LineageSubgraph:
        trace = _trace(trace_id)
        domains, level = _scope(principal, requested_domains, requested_max_clearance)
        with read_lineage_catalog(
            self._factory, principal, domains, require_policies="admin" not in principal.roles
        ) as (snapshot, policies):
            return self._lineage.query_subgraph(
                snapshot,
                principal,
                asset_id,
                trace.correlation_id,
                direction,
                max_depth,
                domains,
                level,
                policies,
            )

    def get_asset_lineage_impact(
        self,
        principal: Principal,
        asset_id: str,
        *,
        trace_id: str | None = None,
        max_depth: int = 3,
        requested_domains: Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
    ) -> LineageImpactReport:
        trace = _trace(trace_id)
        domains, level = _scope(principal, requested_domains, requested_max_clearance)
        with read_lineage_catalog(
            self._factory, principal, domains, require_policies="admin" not in principal.roles
        ) as (snapshot, policies):
            return self._lineage.analyze_impact(
                snapshot,
                principal,
                asset_id,
                trace.correlation_id,
                max_depth,
                domains,
                level,
                policies,
            )

    def list_domains(self, principal: Principal, active_only: bool = True) -> list[DomainSpec]:
        with self._read(principal) as (uow, scope, _):
            return [
                domain
                for domain in uow.domains.list_domains(active_only)
                if domain.domain_id in scope
            ]

    def get_domain_epochs(
        self, principal: Principal, requested_domains: Domains = None
    ) -> dict[str, int]:
        scope, _ = _scope(principal, requested_domains)
        with self._factory() as uow:
            return uow.domains.get_domain_epochs(scope)

    def list_assets(
        self,
        principal: Principal,
        requested_domains: Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
        active_only: bool = True,
    ) -> list[DataAssetSpec]:
        with self._read(principal, requested_domains, requested_max_clearance) as (
            uow,
            domains,
            clearance,
        ):
            return [
                _visible_columns(asset, clearance)
                for asset in uow.data_assets.list_by_scope(domains, clearance, active_only)
            ]

    def search_catalog(
        self,
        principal: Principal,
        query: str,
        requested_domains: Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
        limit: int = 20,
    ) -> list[DataAssetSpec]:
        with self._read(principal, requested_domains, requested_max_clearance) as (
            uow,
            domains,
            clearance,
        ):
            return [
                _visible_columns(asset, clearance)
                for asset in uow.data_assets.search_catalog(
                    query, domains, clearance, _limit(limit)
                )
            ]

    def get_asset(self, principal: Principal, asset_id: str) -> DataAssetSpec:
        with self._read(principal) as (uow, domains, clearance):
            return _visible_columns(_asset(uow, asset_id, domains, clearance), clearance)

    def list_bindings(
        self, principal: Principal, asset_id: str | None = None, requested_domains: Domains = None
    ) -> list[AssetBindingSpec]:
        with self._read(principal, requested_domains) as (uow, domains, clearance):
            if asset_id is not None:
                asset = _asset(uow, asset_id, domains, clearance)
                return [
                    binding
                    for binding in uow.asset_bindings.list_by_asset(asset_id)
                    if binding.domain_id == asset.domain_id
                ]
            assets = {
                (asset.asset_id, asset.domain_id)
                for asset in uow.data_assets.list_by_scope(domains, clearance, False)
            }
            return [
                binding
                for binding in uow.asset_bindings.list_by_domains(domains)
                if (binding.asset_id, binding.domain_id) in assets
            ]

    def list_metrics(
        self,
        principal: Principal,
        requested_domains: Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
    ) -> list[SemanticMetricSpec]:
        with self._read(principal, requested_domains, requested_max_clearance) as (
            uow,
            domains,
            clearance,
        ):
            return uow.semantic_metrics.list_by_scope(domains, clearance)

    def get_metric_by_code(
        self, principal: Principal, domain_id: str, metric_code: str
    ) -> SemanticMetricSpec:
        with self._read(principal, (domain_id,)) as (uow, _, clearance):
            metric = _visible(lambda: uow.semantic_metrics.get_by_code(domain_id, metric_code))
            if not clearance.allows(metric.classification):
                raise AuthorizationDeniedError
            return metric

    def list_policies(
        self, principal: Principal, requested_domains: Domains = None, active_only: bool = True
    ) -> list[RbacPolicySpec]:
        with self._read(principal, requested_domains) as (uow, domains, _):
            if "admin" in principal.roles:
                return uow.rbac_policies.list_by_domains(domains, active_only)
            matches = (
                principal.principal_id,
                *principal.roles,
                *(f"role:{role}" for role in principal.roles),
            )
            return uow.rbac_policies.list_for_principals(matches, domains, active_only)

    def list_quality_snapshots(
        self, principal: Principal, asset_id: str, limit: int = 20
    ) -> list[AssetQualitySnapshot]:
        with self._read(principal) as (uow, domains, clearance):
            _asset(uow, asset_id, domains, clearance)
            return uow.asset_quality_snapshots.list_for_asset(
                asset_id, _limit(limit), domains=domains
            )

    def get_latest_quality_snapshot(
        self, principal: Principal, asset_id: str
    ) -> AssetQualitySnapshot:
        rows = self.list_quality_snapshots(principal, asset_id, 1)
        if not rows:
            raise EntityNotFoundError
        return rows[0]

    def list_audit_traces(self, principal: Principal, limit: int = 50) -> list[AuditTraceRecord]:
        with self._read(principal) as (uow, domains, _):
            owner = None if "admin" in principal.roles else principal.principal_id
            return uow.audit_traces.list_recent(owner, _limit(limit), domains=domains)

    def get_audit_trace(self, principal: Principal, trace_id: str) -> AuditTraceRecord:
        with self._read(principal) as (uow, domains, _):
            record = _visible(lambda: uow.audit_traces.get_by_trace_id(trace_id))
            if (
                "admin" not in principal.roles
                and record.principal_id != principal.principal_id
                or not record.effective_domains
                or not set((*record.requested_domains, *record.effective_domains)).issubset(domains)
            ):
                raise AuthorizationDeniedError
            return record

    def _check_item(
        self,
        uow: ControlPlaneUnitOfWork,
        item: Catalog,
        scope: tuple[str, ...],
        clearance: ClearanceLevel,
    ) -> None:
        if item.domain_id not in scope:
            raise AuthorizationDeniedError
        if isinstance(item, AssetBindingSpec):
            asset = _asset(uow, item.asset_id, scope, clearance)
            _require_column_clearance(asset, clearance)
            if asset.domain_id != item.domain_id:
                raise AuthorizationDeniedError
        elif isinstance(item, DomainSpec):
            if not clearance.allows(item.default_classification):
                raise AuthorizationDeniedError
        elif isinstance(item, RbacPolicySpec):
            if not clearance.allows(item.max_clearance):
                raise AuthorizationDeniedError
        elif not clearance.allows(item.classification):
            raise AuthorizationDeniedError
        elif isinstance(item, DataAssetSpec):
            _require_column_clearance(item, clearance)

    def _write(
        self,
        principal: Principal,
        item: W,
        key: str,
        action: str,
        trace_id: str | None,
        authorize: Callable[[ControlPlaneUnitOfWork], None],
        apply: Callable[[ControlPlaneUnitOfWork, McpTraceCorrelation, str], W],
    ) -> WriteResult[W]:
        trace = _write_trace(principal, trace_id)
        fingerprint = compute_request_fingerprint(
            principal.principal_id, action, key, item.model_dump_json()
        )
        delay = min(self._retry_policy.base_delay_seconds, self._retry_policy.max_delay_seconds)
        for attempt in range(1, self._retry_policy.max_attempts + 1):
            try:
                with self._factory() as uow:
                    entry = uow.audit_traces.get_idempotency_record(trace.correlation_id)
                    if entry is not None:
                        if (entry.principal_id, entry.action, entry.request_fingerprint) != (
                            principal.principal_id,
                            action,
                            fingerprint,
                        ):
                            raise IdempotencyConflictError
                        audit = uow.audit_traces.get_by_trace_id(trace.correlation_id)
                        domains, _ = _scope(principal, audit.effective_domains)
                        uow.domains.get_domain_epochs(domains)
                        authorize(uow)
                        return WriteResult(
                            entity=_response_entity(item, entry),
                            trace_id=trace.correlation_id,
                            idempotent_replay=True,
                        )
                    entity = apply(uow, trace, fingerprint)
                    uow.commit()
                    return WriteResult(entity=entity, trace_id=trace.correlation_id)
            except ConcurrentWriteConflictError:
                if attempt == self._retry_policy.max_attempts:
                    raise
            self._sleep(max(0.0, min(delay, self._jitter(delay))))
            delay = min(self._retry_policy.max_delay_seconds, 2 * delay)
        raise AssertionError("Invalid retry policy")

    def _upsert(
        self,
        principal: Principal,
        item: C,
        key: str,
        table: Callable[[ControlPlaneUnitOfWork], MutableRepository[C]],
        action: str,
        trace_id: str | None,
    ) -> WriteResult[C]:
        scope, clearance = _scope(principal)

        def authorize_replay(uow: ControlPlaneUnitOfWork) -> None:
            self._check_item(uow, item, scope, clearance)
            current = _visible(lambda: table(uow).get_by_id(key))
            self._check_item(uow, current, scope, clearance)
            uow.domains.get_domain_epochs((current.domain_id,))

        def apply(uow: ControlPlaneUnitOfWork, trace: McpTraceCorrelation, fingerprint: str) -> C:
            repo = table(uow)
            self._check_item(uow, item, scope, clearance)
            try:
                old = repo.get_by_id(key)
            except EntityNotFoundError:
                old = None
            affected: tuple[str, ...] = (item.domain_id,)
            if old is not None:
                self._check_item(uow, old, scope, clearance)
                affected = tuple(dict.fromkeys((old.domain_id, item.domain_id)))
            bootstrap = isinstance(item, DomainSpec) and old is None
            if not bootstrap:
                uow.domains.get_domain_epochs(affected)
            if bootstrap and isinstance(item, DomainSpec) and item.domain_epoch != 1:
                raise ScopeValidationError
            repo.upsert(
                item,
                audit=_record(principal, action, trace, affected),
                request_fingerprint=fingerprint,
            )
            return repo.get_by_id(key)

        return self._write(principal, item, key, action, trace_id, authorize_replay, apply)

    def append_quality_snapshot(
        self, principal: Principal, snapshot: AssetQualitySnapshot, trace_id: str | None = None
    ) -> WriteResult[AssetQualitySnapshot]:
        action = "append_quality_snapshot"

        def authorize(uow: ControlPlaneUnitOfWork) -> None:
            scope, clearance = _scope(principal, (snapshot.domain_id,))
            _require_column_clearance(_asset(uow, snapshot.asset_id, scope, clearance), clearance)
            uow.domains.get_domain_epochs(scope)

        def apply(
            uow: ControlPlaneUnitOfWork, trace: McpTraceCorrelation, fingerprint: str
        ) -> AssetQualitySnapshot:
            authorize(uow)
            uow.asset_quality_snapshots.append(snapshot, concurrent_insert=True)
            uow.domains.bump_domain_epoch(snapshot.domain_id)
            audit = _record(principal, action, trace, (snapshot.domain_id,))
            entry = IdempotencyRecord(
                trace_id=audit.trace_id,
                principal_id=audit.principal_id,
                action=action,
                request_fingerprint=fingerprint,
                response_entity=snapshot.model_dump(mode="json"),
            )
            uow.audit_traces.append(audit, idempotency=entry)
            return snapshot

        return self._write(
            principal, snapshot, snapshot.snapshot_id, action, trace_id, authorize, apply
        )

    def upsert_domain(
        self, principal: Principal, item: DomainSpec, trace_id: str | None = None
    ) -> WriteResult[DomainSpec]:
        return self._upsert(
            principal, item, item.domain_id, lambda uow: uow.domains, "upsert_domain", trace_id
        )

    def upsert_asset(
        self, principal: Principal, item: DataAssetSpec, trace_id: str | None = None
    ) -> WriteResult[DataAssetSpec]:
        return self._upsert(
            principal, item, item.asset_id, lambda uow: uow.data_assets, "upsert_asset", trace_id
        )

    def upsert_binding(
        self, principal: Principal, item: AssetBindingSpec, trace_id: str | None = None
    ) -> WriteResult[AssetBindingSpec]:
        return self._upsert(
            principal,
            item,
            item.binding_id,
            lambda uow: uow.asset_bindings,
            "upsert_binding",
            trace_id,
        )

    def upsert_metric(
        self, principal: Principal, item: SemanticMetricSpec, trace_id: str | None = None
    ) -> WriteResult[SemanticMetricSpec]:
        return self._upsert(
            principal,
            item,
            item.metric_id,
            lambda uow: uow.semantic_metrics,
            "upsert_metric",
            trace_id,
        )

    def upsert_policy(
        self, principal: Principal, item: RbacPolicySpec, trace_id: str | None = None
    ) -> WriteResult[RbacPolicySpec]:
        return self._upsert(
            principal,
            item,
            item.policy_id,
            lambda uow: uow.rbac_policies,
            "upsert_policy",
            trace_id,
        )
