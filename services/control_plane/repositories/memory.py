"""Offline implementation with isolated snapshots, atomic publication and conflict detection."""

from abc import abstractmethod
from collections.abc import Iterable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from threading import Lock
from types import TracebackType
from typing import Self

from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    EntityNotFoundError,
    IdempotencyConflictError,
    MissingDomainEpochError,
    PersistenceError,
    TransactionRequiredError,
)
from services.control_plane.repositories.governance import (
    CatalogWrites,
    T,
    checked_epochs,
    checked_limit,
    scope_values,
    valid_epoch,
    validate_audit,
)
from services.control_plane.repositories.idempotency import IdempotencyRecord, checked_record
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.records import MemoryRecords, Rows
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
from services.control_plane.schemas.physical_names import collision_key


@dataclass
class _State:
    records: Rows = field(default_factory=dict)
    domains: dict[str, DomainSpec] = field(default_factory=dict)
    assets: dict[str, DataAssetSpec] = field(default_factory=dict)
    bindings: dict[str, AssetBindingSpec] = field(default_factory=dict)
    metrics: dict[str, SemanticMetricSpec] = field(default_factory=dict)
    policies: dict[str, RbacPolicySpec] = field(default_factory=dict)
    snapshots: dict[str, AssetQualitySnapshot] = field(default_factory=dict)
    idempotency: dict[str, IdempotencyRecord] = field(default_factory=dict)
    audits: dict[str, AuditTraceRecord] = field(default_factory=dict)

    def fork(self) -> "_State":
        # Each transaction owns its dictionaries. Catalog and audit values are
        # frozen contracts containing only scalars and tuples of frozen values.
        # Idempotency responses also contain JSON dictionaries and lists.
        return _State(
            records=self.records.copy(),
            domains=self.domains.copy(),
            assets=self.assets.copy(),
            bindings=self.bindings.copy(),
            metrics=self.metrics.copy(),
            policies=self.policies.copy(),
            snapshots=self.snapshots.copy(),
            idempotency=deepcopy(self.idempotency),
            audits=self.audits.copy(),
        )


class InMemoryControlPlaneStore:
    def __init__(self) -> None:
        self._lock = Lock()
        self._published = _State()

    def is_shadow_swap_committed(self, trace_id: str, swap_token: str) -> bool:
        # Observe the same snapshot pointer that publishes the new epoch and audit.
        with self._lock:
            record = self._published.idempotency.get(trace_id)
            return bool(
                record
                and record.action == "shadow_table_swap"
                and record.response_entity.get("swap_token") == swap_token
            )


class _Session:
    def __init__(self, snapshot: _State | None = None) -> None:
        self.snapshot = snapshot

    @property
    def state(self) -> _State:
        if self.snapshot is None:
            raise TransactionRequiredError("The unit of work has no active transaction")
        return self.snapshot

    @contextmanager
    def savepoint(self) -> Iterator[None]:
        before = self.state.fork()
        try:
            yield
        except BaseException:
            self.snapshot = before
            raise


class _MemoryCatalog(CatalogWrites[T]):
    def __init__(self, session: _Session) -> None:
        self._session = session

    @abstractmethod
    def _table(self, state: _State) -> dict[str, T]: ...

    def _lookup(self, entity_id: str, *, for_update: bool = False) -> T | None:
        return self._table(self._session.state).get(entity_id)

    def _check(self, item: T, old: T | None) -> T:
        return item

    def _put(self, item: T, *, replace: bool, concurrent_insert: bool = False) -> None:
        state = self._session.state
        table = self._table(state)
        key = getattr(item, self.key)
        old = table.get(key)
        if old is not None and not replace:
            raise EntityConflictError(f"Duplicate {self.model.__name__} {key!r}")
        if not isinstance(item, DomainSpec) and item.domain_id not in state.domains:
            raise EntityNotFoundError(f"Missing domain {item.domain_id!r}")
        table[key] = self._check(item, old)

    def _atomic_change(self) -> AbstractContextManager[None]:
        return self._session.savepoint()

    def _move_bindings(self, asset: DataAssetSpec) -> None:
        bindings = self._session.state.bindings
        for key, binding in bindings.items():
            if binding.asset_id == asset.asset_id:
                bindings[key] = binding.model_copy(update={"domain_id": asset.domain_id})

    def _bump_epochs(self, domains: Iterable[str]) -> None:
        for domain in domains:
            _Domains(self._session).bump_domain_epoch(domain)

    def _append_audit(self, audit: AuditTraceRecord, idempotency: IdempotencyRecord | None) -> None:
        _Audits(self._session).append(audit, idempotency=idempotency)


class _Domains(_MemoryCatalog[DomainSpec]):
    key, model = "domain_id", DomainSpec

    def _table(self, state: _State) -> dict[str, DomainSpec]:
        return state.domains

    def _check(self, item: DomainSpec, old: DomainSpec | None) -> DomainSpec:
        if old is None:
            return item
        return item.model_copy(
            update={
                "domain_epoch": valid_epoch(old.domain_id, old.domain_epoch),
                "created_at": old.created_at,
            }
        )

    def create_with_governance(
        self,
        domain: DomainSpec,
        metric: SemanticMetricSpec,
        policies: Sequence[RbacPolicySpec],
        *,
        audit: AuditTraceRecord,
        additional_metrics: Sequence[SemanticMetricSpec] = (),
    ) -> None:
        self._create_with_governance(
            domain,
            metric,
            policies,
            additional_metrics,
            audit,
            _Metrics(self._session),
            _Policies(self._session),
        )

    def lock_epoch_for_recovery(self, domain_id: str) -> None:
        if self._lookup(domain_id, for_update=True) is None:
            raise MissingDomainEpochError("Missing recovery domain")

    def list_domains(self, active_only: bool = True) -> list[DomainSpec]:
        return sorted(
            (d for d in self._session.state.domains.values() if d.is_active or not active_only),
            key=lambda d: d.domain_id,
        )

    def get_domain_epochs(self, domain_ids: Sequence[str]) -> dict[str, int]:
        domain_ids = scope_values(domain_ids)
        domains = self._session.state.domains
        return checked_epochs(
            domain_ids, {key: domains[key].domain_epoch for key in domain_ids if key in domains}
        )

    def active_epochs_for_publication(self, domain_ids: Sequence[str]) -> dict[str, int]:
        epochs = self.get_domain_epochs(domain_ids)
        if any(not self.get_by_id(domain).is_active for domain in epochs):
            raise MissingDomainEpochError("Inactive publication domain")
        return epochs

    def bump_domain_epoch(self, domain_id: str) -> int:
        item = self._lookup(domain_id)
        if item is None:
            raise MissingDomainEpochError(f"Missing epoch for domain {domain_id!r}")
        new_epoch = valid_epoch(domain_id, item.domain_epoch) + 1
        if new_epoch >= 2**63:
            raise PersistenceError(f"Domain epoch exhausted for {domain_id!r}")
        self._session.state.domains[domain_id] = item.model_copy(
            update={
                "domain_epoch": new_epoch,
                "updated_at": datetime.now(UTC),
            }
        )
        return new_epoch


class _Assets(_MemoryCatalog[DataAssetSpec]):
    def publish_knowledge_document(
        self,
        asset: DataAssetSpec,
        binding: AssetBindingSpec,
        *,
        audit: AuditTraceRecord,
        idempotency: IdempotencyRecord,
    ) -> None:
        self._publish_document(_Bindings(self._session), asset, binding, audit, idempotency)

    key, model = "asset_id", DataAssetSpec

    def _table(self, state: _State) -> dict[str, DataAssetSpec]:
        return state.assets

    def _check(self, item: DataAssetSpec, old: DataAssetSpec | None) -> DataAssetSpec:
        if any(
            (a.domain_id, a.asset_name) == (item.domain_id, item.asset_name)
            and a.asset_id != item.asset_id
            for a in self._session.state.assets.values()
        ):
            raise EntityConflictError("Asset name already exists in domain")
        return item

    def list_by_scope(
        self, domains: Sequence[str], max_clearance: ClearanceLevel, active_only: bool = True
    ) -> list[DataAssetSpec]:
        domains = scope_values(domains)
        return sorted(
            (
                a
                for a in self._session.state.assets.values()
                if a.domain_id in domains
                and max_clearance.allows(a.classification)
                and (a.is_active or not active_only)
            ),
            key=lambda a: a.asset_id,
        )

    def search_catalog(
        self, query: str, domains: Sequence[str], max_clearance: ClearanceLevel, limit: int = 20
    ) -> list[DataAssetSpec]:
        needle = query.lower()
        return [
            a
            for a in self.list_by_scope(domains, max_clearance)
            if needle in f"{a.asset_name} {a.description}".lower()
        ][: checked_limit(limit)]


class _Bindings(_MemoryCatalog[AssetBindingSpec]):
    key, model = "binding_id", AssetBindingSpec

    def _table(self, state: _State) -> dict[str, AssetBindingSpec]:
        return state.bindings

    def _check(self, item: AssetBindingSpec, old: AssetBindingSpec | None) -> AssetBindingSpec:
        parent = _Assets(self._session).get_by_id(item.asset_id)
        if parent.domain_id != item.domain_id:
            raise EntityConflictError("Binding domain must match its asset")
        return item

    def list_by_asset(self, asset_id: str) -> list[AssetBindingSpec]:
        return sorted(
            (b for b in self._session.state.bindings.values() if b.asset_id == asset_id),
            key=lambda b: b.binding_id,
        )

    def list_by_domains(self, domains: Sequence[str]) -> list[AssetBindingSpec]:
        domains = scope_values(domains)
        return sorted(
            (b for b in self._session.state.bindings.values() if b.domain_id in domains),
            key=lambda b: b.binding_id,
        )

    def find_by_derived_table(self, derived_warehouse_table: str) -> list[AssetBindingSpec]:
        return [
            b
            for b in self.find_by_derived_tables((derived_warehouse_table,))
            if b.derived_warehouse_table == derived_warehouse_table
        ]

    def find_by_derived_tables(self, names: Sequence[str]) -> list[AssetBindingSpec]:
        targets = {collision_key(n) for n in scope_values(names)}
        return sorted(
            (
                b
                for b in self._session.state.bindings.values()
                if b.derived_warehouse_table and collision_key(b.derived_warehouse_table) in targets
            ),
            key=lambda b: b.binding_id,
        )


class _Metrics(_MemoryCatalog[SemanticMetricSpec]):
    key, model = "metric_id", SemanticMetricSpec

    def _table(self, state: _State) -> dict[str, SemanticMetricSpec]:
        return state.metrics

    def _check(
        self, item: SemanticMetricSpec, old: SemanticMetricSpec | None
    ) -> SemanticMetricSpec:
        if any(
            (m.domain_id, m.metric_code) == (item.domain_id, item.metric_code)
            and m.metric_id != item.metric_id
            for m in self._session.state.metrics.values()
        ):
            raise EntityConflictError("Metric code already exists in domain")
        return item

    def get_by_code(self, domain_id: str, metric_code: str) -> SemanticMetricSpec:
        for m in self._session.state.metrics.values():
            if (m.domain_id, m.metric_code) == (domain_id, metric_code):
                return m
        raise EntityNotFoundError(f"Missing metric {domain_id!r}/{metric_code!r}")

    def list_by_scope(
        self, domains: Sequence[str], max_clearance: ClearanceLevel, active_only: bool = True
    ) -> list[SemanticMetricSpec]:
        domains = scope_values(domains)
        return sorted(
            (
                m
                for m in self._session.state.metrics.values()
                if (m.is_active or not active_only)
                and m.domain_id in domains
                and max_clearance.allows(m.classification)
            ),
            key=lambda m: m.metric_id,
        )


class _Policies(_MemoryCatalog[RbacPolicySpec]):
    key, model = "policy_id", RbacPolicySpec

    def _table(self, state: _State) -> dict[str, RbacPolicySpec]:
        return state.policies

    def list_by_domains(
        self, domains: Sequence[str], active_only: bool = True
    ) -> list[RbacPolicySpec]:
        scope = scope_values(domains)
        return sorted(
            (
                p
                for p in self._session.state.policies.values()
                if p.domain_id in scope and (p.is_active or not active_only)
            ),
            key=lambda p: p.policy_id,
        )

    def list_for_principals(
        self, principal_matches: Sequence[str], domains: Sequence[str], active_only: bool = True
    ) -> list[RbacPolicySpec]:
        principal_matches = scope_values(principal_matches)
        domains = scope_values(domains)
        return sorted(
            (
                p
                for p in self._session.state.policies.values()
                if p.principal_match in principal_matches
                and p.domain_id in domains
                and (p.is_active or not active_only)
            ),
            key=lambda p: p.policy_id,
        )


class _Snapshots:
    def __init__(self, session: _Session) -> None:
        self._session = session

    def append(self, snapshot: AssetQualitySnapshot, *, concurrent_insert: bool = False) -> None:
        state = self._session.state
        snapshot = AssetQualitySnapshot.model_validate(snapshot)
        if snapshot.snapshot_id in state.snapshots:
            raise EntityConflictError("Duplicate snapshot ID")
        if snapshot.domain_id not in state.domains or snapshot.asset_id not in state.assets:
            raise EntityNotFoundError("Missing snapshot domain or asset")
        state.snapshots[snapshot.snapshot_id] = snapshot

    def list_for_asset(
        self, asset_id: str, limit: int = 20, *, domains: Sequence[str] | None = None
    ) -> list[AssetQualitySnapshot]:
        domains = scope_values(domains) if domains is not None else None
        items = sorted(
            (
                s
                for s in self._session.state.snapshots.values()
                if s.asset_id == asset_id and (domains is None or s.domain_id in domains)
            ),
            key=lambda s: s.snapshot_id,
        )
        return sorted(items, key=lambda s: s.checked_at, reverse=True)[: checked_limit(limit)]

    def get_latest_for_asset(self, asset_id: str) -> AssetQualitySnapshot:
        rows = self.list_for_asset(asset_id, 1)
        if not rows:
            raise EntityNotFoundError(f"No quality snapshot for {asset_id!r}")
        return rows[0]


class _Audits:
    def __init__(self, session: _Session) -> None:
        self._session = session

    def append(
        self, record: AuditTraceRecord, *, idempotency: IdempotencyRecord | None = None
    ) -> None:
        rows = self._session.state.audits
        record = validate_audit(record)
        if record.trace_id in rows:
            raise EntityConflictError("Duplicate audit trace ID")
        if idempotency is not None:
            self._session.state.idempotency[record.trace_id] = checked_record(
                idempotency, record.trace_id, record.principal_id, record.action
            ).model_copy(deep=True)
        rows[record.trace_id] = record

    def get_idempotency_record(self, trace_id: str) -> IdempotencyRecord | None:
        state = self._session.state
        audit = state.audits.get(trace_id)
        if audit is None:
            return None
        record = state.idempotency.get(trace_id)
        if record is None:
            raise IdempotencyConflictError
        return checked_record(record, trace_id, audit.principal_id, audit.action).model_copy(
            deep=True
        )

    def get_by_trace_id(self, trace_id: str) -> AuditTraceRecord:
        try:
            return self._session.state.audits[trace_id]
        except KeyError as exc:
            raise EntityNotFoundError(f"Missing audit trace {trace_id!r}") from exc

    def list_recent(
        self,
        principal_id: str | None = None,
        limit: int = 50,
        *,
        domains: Sequence[str] | None = None,
    ) -> list[AuditTraceRecord]:
        domains = scope_values(domains) if domains is not None else None
        items = sorted(
            (
                r
                for r in self._session.state.audits.values()
                if (principal_id is None or r.principal_id == principal_id)
                and (
                    domains is None
                    or (
                        r.effective_domains
                        and set((*r.requested_domains, *r.effective_domains)).issubset(domains)
                    )
                )
            ),
            key=lambda r: r.trace_id,
        )
        return sorted(items, key=lambda r: r.created_at, reverse=True)[: checked_limit(limit)]


class InMemoryControlPlaneUnitOfWork(ControlPlaneUnitOfWork):
    def __init__(self, store: InMemoryControlPlaneStore) -> None:
        self._store = store
        self._base: _State | None = None
        self._bind(_Session())

    def _bind(self, session: _Session) -> None:
        self._read_only = False
        self._session = session
        self.domains = _Domains(session)
        self.records = MemoryRecords(lambda: session.state.records)
        self.data_assets = _Assets(session)
        self.asset_bindings = _Bindings(session)
        self.semantic_metrics = _Metrics(session)
        self.rbac_policies = _Policies(session)
        self.asset_quality_snapshots = _Snapshots(session)
        self.audit_traces = _Audits(session)

    def __enter__(self) -> Self:
        if self._base is not None:
            raise TransactionRequiredError("Unit of work already entered")
        with self._store._lock:
            self._base = self._store._published
        self._bind(_Session(self._base.fork()))
        return self

    def set_queue_claim(self) -> None:
        # The store's compare-and-swap still guards the complete snapshot.
        if self._session.snapshot is None:
            raise TransactionRequiredError("No active snapshot")

    def set_read_only(self) -> None:
        if self._session.snapshot is None:
            raise TransactionRequiredError("No active snapshot")
        self._read_only = True

    def commit(self) -> None:
        state = self._session.state
        try:
            if state != self._base:
                if self._read_only:
                    raise PersistenceError("Cannot publish changes in a read-only snapshot")
                # Build privately. Readers of the commit witness only wait for the pointer swap.
                ready = state.fork()
                with self._store._lock:
                    if self._store._published is not self._base:
                        raise ConcurrentWriteConflictError(
                            "Concurrent write invalidated this snapshot"
                        )
                    self._store._published = ready
        finally:
            self._session.snapshot = None

    def rollback(self) -> None:
        if self._session.snapshot is None:
            raise TransactionRequiredError("No transaction to roll back")
        self._session.snapshot = None

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._session.snapshot is not None:
            self.rollback()
        self._base = None
