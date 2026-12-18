"""Control plane persistence API. Singular lookups raise EntityNotFoundError."""

from collections.abc import Sequence
from types import TracebackType
from typing import Protocol, Self, TypeVar

from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.repositories.records import RecordRepository
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AuditTraceRecord,
    ClearanceLevel,
    DataAssetSpec,
    DomainSpec,
    RbacPolicySpec,
    SemanticMetricSpec,
)

T = TypeVar("T")


class MutableRepository(Protocol[T]):
    def create(self, item: T, /, *, audit: AuditTraceRecord | None = None) -> None: ...
    def upsert(
        self,
        item: T,
        /,
        *,
        audit: AuditTraceRecord | None = None,
        request_fingerprint: str | None = None,
    ) -> None: ...
    def get_by_id(self, entity_id: str) -> T: ...


class DomainRepository(MutableRepository[DomainSpec], Protocol):
    def create_with_governance(
        self,
        domain: DomainSpec,
        metric: SemanticMetricSpec,
        policies: Sequence[RbacPolicySpec],
        *,
        audit: AuditTraceRecord,
        additional_metrics: Sequence[SemanticMetricSpec] = (),
    ) -> None: ...

    def lock_epoch_for_recovery(self, domain_id: str) -> None: ...
    def list_domains(self, active_only: bool = True) -> list[DomainSpec]: ...
    def active_epochs_for_publication(self, domain_ids: Sequence[str]) -> dict[str, int]: ...
    def bump_domain_epoch(self, domain_id: str) -> int: ...
    def get_domain_epochs(self, domain_ids: Sequence[str]) -> dict[str, int]: ...


class DataAssetRepository(MutableRepository[DataAssetSpec], Protocol):
    def publish_knowledge_document(
        self,
        asset: DataAssetSpec,
        binding: AssetBindingSpec,
        *,
        audit: AuditTraceRecord,
        idempotency: IdempotencyRecord,
    ) -> None: ...

    def list_by_scope(
        self, domains: Sequence[str], max_clearance: ClearanceLevel, active_only: bool = True
    ) -> list[DataAssetSpec]: ...
    def search_catalog(
        self, query: str, domains: Sequence[str], max_clearance: ClearanceLevel, limit: int = 20
    ) -> list[DataAssetSpec]: ...


class AssetBindingRepository(MutableRepository[AssetBindingSpec], Protocol):
    def publish_shadow_binding(
        self, binding: AssetBindingSpec, *, audit: AuditTraceRecord, idempotency: IdempotencyRecord
    ) -> None: ...

    def list_by_asset(self, asset_id: str) -> list[AssetBindingSpec]: ...
    def list_by_domains(self, domains: Sequence[str]) -> list[AssetBindingSpec]: ...
    def find_by_derived_tables(self, names: Sequence[str]) -> list[AssetBindingSpec]: ...
    def find_by_derived_table(self, derived_warehouse_table: str) -> list[AssetBindingSpec]: ...


class SemanticMetricRepository(MutableRepository[SemanticMetricSpec], Protocol):
    def get_by_code(self, domain_id: str, metric_code: str) -> SemanticMetricSpec: ...
    def list_by_scope(
        self, domains: Sequence[str], max_clearance: ClearanceLevel, active_only: bool = True
    ) -> list[SemanticMetricSpec]: ...


class RbacPolicyRepository(MutableRepository[RbacPolicySpec], Protocol):
    def list_by_domains(
        self, domains: Sequence[str], active_only: bool = True
    ) -> list[RbacPolicySpec]: ...

    def list_for_principals(
        self, principal_matches: Sequence[str], domains: Sequence[str], active_only: bool = True
    ) -> list[RbacPolicySpec]: ...


class AssetQualitySnapshotRepository(Protocol):
    def append(
        self, snapshot: AssetQualitySnapshot, *, concurrent_insert: bool = False
    ) -> None: ...
    def get_latest_for_asset(self, asset_id: str) -> AssetQualitySnapshot: ...
    def list_for_asset(
        self, asset_id: str, limit: int = 20, *, domains: Sequence[str] | None = None
    ) -> list[AssetQualitySnapshot]: ...


class AuditTraceRepository(Protocol):
    def append(
        self, record: AuditTraceRecord, *, idempotency: IdempotencyRecord | None = None
    ) -> None: ...
    def get_idempotency_record(self, trace_id: str) -> IdempotencyRecord | None: ...
    def get_by_trace_id(self, trace_id: str) -> AuditTraceRecord: ...
    def list_recent(
        self,
        principal_id: str | None = None,
        limit: int = 50,
        *,
        domains: Sequence[str] | None = None,
    ) -> list[AuditTraceRecord]: ...


class ControlPlaneUnitOfWork(Protocol):
    records: RecordRepository
    domains: DomainRepository
    data_assets: DataAssetRepository
    asset_bindings: AssetBindingRepository
    semantic_metrics: SemanticMetricRepository
    rbac_policies: RbacPolicyRepository
    asset_quality_snapshots: AssetQualitySnapshotRepository
    audit_traces: AuditTraceRepository

    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...
    def set_read_only(self) -> None: ...
    def set_queue_claim(self) -> None: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
