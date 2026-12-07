"""Shared write path for catalog changes, epoch invalidation and security audit."""

from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from contextlib import AbstractContextManager
from typing import Generic, TypeVar, cast

from services.control_plane.repositories.errors import (
    EntityNotFoundError,
    MissingDomainEpochError,
    PersistenceError,
)
from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetType,
    AuditTraceRecord,
    DataAssetSpec,
    DomainSpec,
    RbacPolicySpec,
    SemanticMetricSpec,
)

CatalogItem = DomainSpec | DataAssetSpec | AssetBindingSpec | SemanticMetricSpec | RbacPolicySpec
T = TypeVar("T", bound=CatalogItem)


def valid_epoch(domain_id: str, epoch: object) -> int:
    if type(epoch) is not int or not 1 <= epoch <= 2**63 - 1:
        raise MissingDomainEpochError(f"Invalid or missing epoch for domain {domain_id!r}")
    return epoch


def checked_epochs(domain_ids: Sequence[str], epochs: dict[str, int]) -> dict[str, int]:
    return {key: valid_epoch(key, epochs.get(key)) for key in domain_ids}


def scope_values(values: Sequence[str]) -> list[str]:
    if isinstance(values, (str, bytes)):
        raise PersistenceError("Scope must be a sequence of identifiers")
    return list(values)


def checked_limit(limit: int) -> int:
    if type(limit) is not int or limit < 0:
        raise PersistenceError("limit must be a nonnegative integer")
    return limit


def validate_audit(record: AuditTraceRecord) -> AuditTraceRecord:
    record = AuditTraceRecord.model_validate(record)
    if record.mcp_session_id != f"mcp_{record.trace_id}":
        raise PersistenceError("Audit session does not match trace_id")
    return record


def _affected_domains(old: CatalogItem | None, new: CatalogItem) -> set[str]:
    if old == new:
        return set()
    if isinstance(new, (RbacPolicySpec, SemanticMetricSpec)):
        return {new.domain_id} if old is None else {old.domain_id, new.domain_id}
    if isinstance(old, DataAssetSpec) and isinstance(new, DataAssetSpec):
        if (old.domain_id, old.classification, old.is_active, old.schema_columns) != (
            new.domain_id,
            new.classification,
            new.is_active,
            new.schema_columns,
        ):
            return {old.domain_id, new.domain_id}
    if isinstance(old, DomainSpec) and isinstance(new, DomainSpec):
        if (old.default_classification, old.is_active) != (
            new.default_classification,
            new.is_active,
        ):
            return {new.domain_id}
    if isinstance(old, AssetBindingSpec) and isinstance(new, AssetBindingSpec):
        return {old.domain_id, new.domain_id}
    return set()


class CatalogWrites(ABC, Generic[T]):
    """Every governed mutation, including a direct upsert, uses this write path."""

    model: type[T]
    key: str

    @abstractmethod
    def _lookup(self, entity_id: str, *, for_update: bool = False) -> T | None: ...

    @abstractmethod
    def _put(self, item: T, *, replace: bool, concurrent_insert: bool = False) -> None: ...

    @abstractmethod
    def _atomic_change(self) -> AbstractContextManager[object]: ...

    @abstractmethod
    def _move_bindings(self, asset: DataAssetSpec) -> None: ...

    @abstractmethod
    def _bump_epochs(self, domains: Iterable[str]) -> None: ...

    @abstractmethod
    def _append_audit(
        self, audit: AuditTraceRecord, idempotency: IdempotencyRecord | None
    ) -> None: ...

    def create(self, item: T, /, *, audit: AuditTraceRecord | None = None) -> None:
        self._save(item, replace=False, audit=audit)

    def upsert(
        self,
        item: T,
        /,
        *,
        audit: AuditTraceRecord | None = None,
        request_fingerprint: str | None = None,
    ) -> None:
        self._save(item, replace=True, audit=audit, request_fingerprint=request_fingerprint)

    def get_by_id(self, entity_id: str) -> T:
        item = self._lookup(entity_id)
        if item is None:
            raise EntityNotFoundError(f"Missing {self.model.__name__} {entity_id!r}")
        return item

    def publish_shadow_binding(
        self: "CatalogWrites[AssetBindingSpec]",
        binding: AssetBindingSpec,
        *,
        audit: AuditTraceRecord,
        idempotency: IdempotencyRecord,
    ) -> None:
        self._publish_binding_revision(binding, audit=audit, idempotency=idempotency)

    def _publish_binding_revision(
        self: "CatalogWrites[AssetBindingSpec]",
        binding: AssetBindingSpec,
        *,
        audit: AuditTraceRecord,
        idempotency: IdempotencyRecord,
    ) -> None:
        """A new physical generation invalidates even a byte-identical binding."""
        binding = AssetBindingSpec.model_validate(binding)
        with self._atomic_change():
            old = self._lookup(binding.binding_id, for_update=True)
            if old and (old.asset_id, old.domain_id) != (binding.asset_id, binding.domain_id):
                raise PersistenceError("Binding ownership changed")
            self._put(binding, replace=old is not None, concurrent_insert=True)
            self._bump_epochs((binding.domain_id,))
            self._append_audit(validate_audit(audit), idempotency)

    def _create_with_governance(
        self: "CatalogWrites[DomainSpec]",
        domain: DomainSpec,
        metric: SemanticMetricSpec,
        policies: Sequence[RbacPolicySpec],
        additional_metrics: Sequence[SemanticMetricSpec],
        audit: AuditTraceRecord,
        metrics: "CatalogWrites[SemanticMetricSpec]",
        grants: "CatalogWrites[RbacPolicySpec]",
    ) -> None:
        """Insert the first catalog generation. Existing domains always conflict."""
        if (
            domain.domain_epoch != 1
            or any(m.domain_id != domain.domain_id for m in (metric, *additional_metrics))
            or any(p.domain_id != domain.domain_id for p in policies)
            or audit.effective_domains != (domain.domain_id,)
        ):
            raise PersistenceError("Invalid initial catalog generation")
        with self._atomic_change():
            self.create(domain)
            for m in (metric, *additional_metrics):
                metrics._put(SemanticMetricSpec.model_validate(m), replace=False)
            for p in policies:
                grants._put(RbacPolicySpec.model_validate(p), replace=False)
            self._append_audit(validate_audit(audit), None)

    def _publish_document(
        self: "CatalogWrites[DataAssetSpec]",
        bindings: "CatalogWrites[AssetBindingSpec]",
        asset: DataAssetSpec,
        binding: AssetBindingSpec,
        audit: AuditTraceRecord,
        idempotency: IdempotencyRecord,
    ) -> None:
        asset = DataAssetSpec.model_validate(asset)
        binding = AssetBindingSpec.model_validate(binding)
        if (
            asset.asset_type != AssetType.KNOWLEDGE_DOC
            or not binding.knowledge_document_id
            or (asset.asset_id, asset.domain_id) != (binding.asset_id, binding.domain_id)
        ):
            raise PersistenceError("Invalid knowledge publication")
        with self._atomic_change():
            old = self._lookup(asset.asset_id, for_update=True)
            if old and (old.domain_id, old.asset_type) != (asset.domain_id, asset.asset_type):
                raise PersistenceError("Knowledge asset ownership changed")
            self._put(asset, replace=old is not None, concurrent_insert=True)
            bindings._publish_binding_revision(binding, audit=audit, idempotency=idempotency)

    def _save(
        self,
        item: T,
        *,
        replace: bool,
        audit: AuditTraceRecord | None,
        request_fingerprint: str | None = None,
    ) -> None:
        if isinstance(item, DomainSpec):
            valid_epoch(item.domain_id, item.domain_epoch)
        item = cast(T, self.model.model_validate(item))
        old = self._lookup(getattr(item, self.key), for_update=True) if replace else None
        domains = _affected_domains(old, item)
        if audit is None:
            if domains or request_fingerprint is not None:
                raise PersistenceError("An audit record is required for this governance change")
            self._put(item, replace=old is not None)
            return

        audit = validate_audit(audit)
        with self._atomic_change():
            self._put(
                item, replace=old is not None, concurrent_insert=request_fingerprint is not None
            )
            if isinstance(old, DataAssetSpec) and isinstance(item, DataAssetSpec):
                if old.domain_id != item.domain_id:
                    self._move_bindings(item)
            key = getattr(item, self.key)
            if (
                request_fingerprint is not None
                and not domains
                and not (old is None and isinstance(item, DomainSpec))
            ):
                if self.get_by_id(key) != old:
                    domains.add(item.domain_id)
            self._bump_epochs(sorted(domains))
            replay = None
            if request_fingerprint is not None:
                replay = IdempotencyRecord(
                    trace_id=audit.trace_id,
                    principal_id=audit.principal_id,
                    action=audit.action,
                    request_fingerprint=request_fingerprint,
                    response_entity=self.get_by_id(key).model_dump(mode="json"),
                )
            self._append_audit(audit, replay)
