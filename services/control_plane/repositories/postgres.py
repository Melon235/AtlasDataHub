"""Parameterized control_plane SQL. All connections and transactions belong to the caller."""

from collections.abc import Iterable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from typing import Generic, LiteralString, Protocol, TypeVar

import psycopg
from psycopg import errors, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import DictRow, RowFactory, dict_row
from psycopg.types.json import Jsonb

from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    EntityNotFoundError,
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
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AuditTraceRecord,
    ClearanceLevel,
    DataAssetSpec,
    DomainSpec,
    FrozenContractModel,
    RbacPolicySpec,
    SemanticMetricSpec,
)
from services.control_plane.schemas.physical_names import NAME_FROM, NAME_TO, collision_key


class RowCursor(Protocol):
    def execute(self, query: sql.Composed | sql.SQL, params: Sequence[object], /) -> object: ...
    def fetchall(self) -> list[DictRow]: ...


class ConnectionInfo(Protocol):
    @property
    def transaction_status(self) -> TransactionStatus: ...


class SqlConnection(Protocol):
    @property
    def info(self) -> ConnectionInfo: ...
    def cursor(self, *, row_factory: RowFactory[DictRow]) -> AbstractContextManager[RowCursor]: ...
    def transaction(self) -> AbstractContextManager[object]: ...


@contextmanager
def database_errors() -> Iterator[None]:
    try:
        yield
    except (errors.SerializationFailure, errors.DeadlockDetected) as exc:
        raise ConcurrentWriteConflictError from exc
    except errors.UniqueViolation as exc:
        raise EntityConflictError("Conflicting control plane write") from exc
    except errors.ForeignKeyViolation as exc:
        raise EntityNotFoundError("Referenced control plane entity does not exist") from exc
    except psycopg.Error as exc:
        raise PersistenceError("Control plane database operation failed") from exc


def _levels(ceiling: ClearanceLevel) -> list[str]:
    return [level.value for level in ClearanceLevel if ceiling.allows(level)]


M = TypeVar("M", bound=FrozenContractModel)


class _Table(Generic[M]):
    table: str
    model: type[M]
    key: str
    json_columns: tuple[str, ...] = ()

    def __init__(self, connection: SqlConnection) -> None:
        self._conn = connection

    def _rows(
        self, query: sql.Composed | sql.SQL, params: Sequence[object], *, fetch: bool = True
    ) -> list[DictRow]:
        with database_errors():
            if self._conn.info.transaction_status != TransactionStatus.INTRANS:
                raise TransactionRequiredError("An active control plane transaction is required")
            with self._conn.cursor(row_factory=dict_row) as cursor:
                cursor.execute(query, params)
                return cursor.fetchall() if fetch else []

    def _select(self, clause: sql.Composable, params: Sequence[object]) -> list[M]:
        columns = sql.SQL(", ").join(map(sql.Identifier, self.model.model_fields))
        query = sql.SQL("SELECT {} FROM {} ").format(columns, sql.Identifier(self.table)) + clause
        return [self._decode(row) for row in self._rows(query, params)]

    def _decode(self, row: DictRow) -> M:
        return self.model.model_validate(row)

    def _lookup(self, entity_id: str, *, for_update: bool = False) -> M | None:
        clause = sql.SQL("WHERE {} = %s").format(sql.Identifier(self.key))
        if for_update:
            clause += sql.SQL(" FOR UPDATE")
        rows = self._select(clause, (entity_id,))
        return rows[0] if rows else None

    def _insert(
        self,
        item: M,
        *,
        replace: bool = False,
        concurrent_insert: bool = False,
        audit_payload: Jsonb | None = None,
    ) -> None:
        # SQL identifiers come exclusively from the table mapping and frozen contract.
        fields = list(self.model.model_fields)
        if audit_payload is not None:
            fields.append("audit_payload")
        columns = sql.SQL(", ").join(map(sql.Identifier, fields))
        values = sql.SQL(", ").join(sql.Placeholder() for _ in fields)
        query = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            sql.Identifier(self.table), columns, values
        )
        if replace:
            # Epochs and creation times belong to the stored row across updates.
            assignments: list[sql.Composable] = [
                sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(field))
                for field in fields
                if field not in (self.key, "created_at", "domain_epoch")
            ]
            if "updated_at" not in fields:
                assignments.append(sql.SQL("updated_at = CURRENT_TIMESTAMP"))
            query += sql.SQL(" ON CONFLICT ({}) DO UPDATE SET {}").format(
                sql.Identifier(self.key), sql.SQL(", ").join(assignments)
            )
        data = item.model_dump(mode="json")
        if audit_payload is not None:
            data["audit_payload"] = audit_payload
        params = tuple(
            Jsonb(data[name]) if name in self.json_columns else data[name] for name in fields
        )
        if concurrent_insert and not replace:
            # At SERIALIZABLE an invisible concurrent winner causes SQLSTATE 40001.
            # A conflict visible to this snapshot is a permanent business conflict.
            if not self._rows(query + sql.SQL(" ON CONFLICT DO NOTHING RETURNING 1"), params):
                raise EntityConflictError("Duplicate control plane entity")
        else:
            self._rows(query, params, fetch=False)


class _CatalogTable(_Table[T], CatalogWrites[T]):
    def _put(self, item: T, *, replace: bool, concurrent_insert: bool = False) -> None:
        self._insert(item, replace=replace, concurrent_insert=concurrent_insert)

    @contextmanager
    def _atomic_change(self) -> Iterator[None]:
        # The UoW has already opened the outer transaction. This is a savepoint.
        with database_errors():
            if self._conn.info.transaction_status != TransactionStatus.INTRANS:
                raise TransactionRequiredError("Governance requires an active outer transaction")
            with self._conn.transaction():
                yield

    def _move_bindings(self, asset: DataAssetSpec) -> None:
        self._rows(
            sql.SQL(
                "UPDATE asset_bindings SET domain_id = %s, updated_at = CURRENT_TIMESTAMP "
                "WHERE asset_id = %s"
            ),
            (asset.domain_id, asset.asset_id),
            fetch=False,
        )

    def _bump_epochs(self, domains: Iterable[str]) -> None:
        repo = PostgresDomainRepository(self._conn)
        for domain in domains:
            repo.bump_domain_epoch(domain)

    def _append_audit(self, audit: AuditTraceRecord, idempotency: IdempotencyRecord | None) -> None:
        PostgresAuditTraceRepository(self._conn).append(audit, idempotency=idempotency)


class PostgresDomainRepository(_CatalogTable[DomainSpec]):
    table, key, model = "domains", "domain_id", DomainSpec

    def _decode(self, row: DictRow) -> DomainSpec:
        # A missing epoch in storage must never pick up the DTO's creation default.
        valid_epoch(row["domain_id"], row.get("domain_epoch"))
        return super()._decode(row)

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
            PostgresSemanticMetricRepository(self._conn),
            PostgresRbacPolicyRepository(self._conn),
        )

    def lock_epoch_for_recovery(self, domain_id: str) -> None:
        if self._lookup(domain_id, for_update=True) is None:
            raise MissingDomainEpochError("Missing recovery domain")

    def list_domains(self, active_only: bool = True) -> list[DomainSpec]:
        return self._select(
            sql.SQL("WHERE (%s OR is_active) ORDER BY domain_id"), (not active_only,)
        )

    def get_domain_epochs(self, domain_ids: Sequence[str]) -> dict[str, int]:
        domain_ids = scope_values(domain_ids)
        rows = self._rows(
            sql.SQL("SELECT domain_id, domain_epoch FROM domains WHERE domain_id = ANY(%s)"),
            (domain_ids,),
        )
        epochs = {r["domain_id"]: valid_epoch(r["domain_id"], r.get("domain_epoch")) for r in rows}
        return checked_epochs(domain_ids, epochs)

    def active_epochs_for_publication(self, domain_ids: Sequence[str]) -> dict[str, int]:
        domains = scope_values(domain_ids)
        rows = self._rows(
            sql.SQL(
                "SELECT domain_id, domain_epoch FROM domains WHERE domain_id = ANY(%s) "
                "AND is_active ORDER BY domain_id FOR SHARE"
            ),
            (domains,),
        )
        return checked_epochs(
            domains,
            {
                row["domain_id"]: valid_epoch(row["domain_id"], row.get("domain_epoch"))
                for row in rows
            },
        )

    def bump_domain_epoch(self, domain_id: str) -> int:
        rows = self._rows(
            sql.SQL(
                "UPDATE domains SET domain_epoch = domain_epoch + 1, "
                "updated_at = CURRENT_TIMESTAMP WHERE domain_id = %s AND domain_epoch >= 1 "
                "RETURNING domain_epoch"
            ),
            (domain_id,),
        )
        if not rows:
            raise MissingDomainEpochError(f"Missing epoch for domain {domain_id!r}")
        return valid_epoch(domain_id, rows[0]["domain_epoch"])


_SCOPE: LiteralString = "WHERE domain_id = ANY(%s) AND classification = ANY(%s) "


class PostgresDataAssetRepository(_CatalogTable[DataAssetSpec]):
    def publish_knowledge_document(
        self,
        asset: DataAssetSpec,
        binding: AssetBindingSpec,
        *,
        audit: AuditTraceRecord,
        idempotency: IdempotencyRecord,
    ) -> None:
        self._publish_document(
            PostgresAssetBindingRepository(self._conn), asset, binding, audit, idempotency
        )

    table, key, model = "data_assets", "asset_id", DataAssetSpec
    json_columns = ("schema_columns",)

    def list_by_scope(
        self, domains: Sequence[str], max_clearance: ClearanceLevel, active_only: bool = True
    ) -> list[DataAssetSpec]:
        return self._select(
            sql.SQL(_SCOPE + "AND (%s OR is_active) ORDER BY asset_id"),
            (scope_values(domains), _levels(max_clearance), not active_only),
        )

    def search_catalog(
        self, query: str, domains: Sequence[str], max_clearance: ClearanceLevel, limit: int = 20
    ) -> list[DataAssetSpec]:
        # Escape LIKE wildcards so the same literal substring is searched in both adapters.
        literal = query.replace("!", "!!").replace("%", "!%").replace("_", "!_")
        return self._select(
            sql.SQL(
                _SCOPE + "AND is_active AND (asset_name || ' ' || description) "
                "ILIKE %s ESCAPE '!' ORDER BY asset_id LIMIT %s"
            ),
            (scope_values(domains), _levels(max_clearance), f"%{literal}%", checked_limit(limit)),
        )


class PostgresAssetBindingRepository(_CatalogTable[AssetBindingSpec]):
    table, key, model = "asset_bindings", "binding_id", AssetBindingSpec

    def _put(
        self, item: AssetBindingSpec, *, replace: bool, concurrent_insert: bool = False
    ) -> None:
        parent = PostgresDataAssetRepository(self._conn)._lookup(item.asset_id, for_update=True)
        if parent is None:
            raise EntityNotFoundError(f"Missing asset {item.asset_id!r}")
        if parent.domain_id != item.domain_id:
            PostgresDomainRepository(self._conn).get_by_id(item.domain_id)
            raise EntityConflictError("Binding domain must match its asset")
        super()._put(item, replace=replace, concurrent_insert=concurrent_insert)

    def list_by_asset(self, asset_id: str) -> list[AssetBindingSpec]:
        return self._select(sql.SQL("WHERE asset_id = %s ORDER BY binding_id"), (asset_id,))

    def list_by_domains(self, domains: Sequence[str]) -> list[AssetBindingSpec]:
        return self._select(
            sql.SQL("WHERE domain_id = ANY(%s) ORDER BY binding_id"), (scope_values(domains),)
        )

    def find_by_derived_tables(self, names: Sequence[str]) -> list[AssetBindingSpec]:
        return self._select(
            sql.SQL(
                "WHERE translate(derived_warehouse_table, {}, {}) = ANY(%s) ORDER BY binding_id"
            ).format(sql.Literal(NAME_FROM), sql.Literal(NAME_TO)),
            ([collision_key(n) for n in scope_values(names)],),
        )

    def find_by_derived_table(self, derived_warehouse_table: str) -> list[AssetBindingSpec]:
        return self._select(
            sql.SQL("WHERE derived_warehouse_table = %s ORDER BY binding_id"),
            (derived_warehouse_table,),
        )


class PostgresSemanticMetricRepository(_CatalogTable[SemanticMetricSpec]):
    table, key, model = "semantic_metrics", "metric_id", SemanticMetricSpec

    def get_by_code(self, domain_id: str, metric_code: str) -> SemanticMetricSpec:
        rows = self._select(
            sql.SQL("WHERE domain_id = %s AND metric_code = %s"), (domain_id, metric_code)
        )
        if not rows:
            raise EntityNotFoundError(f"Missing metric {domain_id!r}/{metric_code!r}")
        return rows[0]

    def list_by_scope(
        self, domains: Sequence[str], max_clearance: ClearanceLevel, active_only: bool = True
    ) -> list[SemanticMetricSpec]:
        return self._select(
            sql.SQL(_SCOPE + "AND (%s OR is_active) ORDER BY metric_id"),
            (scope_values(domains), _levels(max_clearance), not active_only),
        )


class PostgresRbacPolicyRepository(_CatalogTable[RbacPolicySpec]):
    table, key, model = "rbac_policies", "policy_id", RbacPolicySpec
    json_columns = ("allowed_assets", "denied_columns")

    def list_by_domains(
        self, domains: Sequence[str], active_only: bool = True
    ) -> list[RbacPolicySpec]:
        return self._select(
            sql.SQL("WHERE domain_id = ANY(%s) AND (%s OR is_active) ORDER BY policy_id"),
            (scope_values(domains), not active_only),
        )

    def list_for_principals(
        self, principal_matches: Sequence[str], domains: Sequence[str], active_only: bool = True
    ) -> list[RbacPolicySpec]:
        return self._select(
            sql.SQL(
                "WHERE principal_match = ANY(%s) AND domain_id = ANY(%s) "
                "AND (%s OR is_active) ORDER BY policy_id"
            ),
            (scope_values(principal_matches), scope_values(domains), not active_only),
        )


class PostgresAssetQualitySnapshotRepository(_Table[AssetQualitySnapshot]):
    table, key, model = "asset_quality_snapshots", "snapshot_id", AssetQualitySnapshot

    def append(self, snapshot: AssetQualitySnapshot, *, concurrent_insert: bool = False) -> None:
        self._insert(self.model.model_validate(snapshot), concurrent_insert=concurrent_insert)

    def list_for_asset(
        self, asset_id: str, limit: int = 20, *, domains: Sequence[str] | None = None
    ) -> list[AssetQualitySnapshot]:
        if domains is not None:
            return self._select(
                sql.SQL(
                    "WHERE asset_id = %s AND domain_id = ANY(%s) ORDER BY checked_at DESC, snapshot_id LIMIT %s"
                ),
                (asset_id, scope_values(domains), checked_limit(limit)),
            )
        return self._select(
            sql.SQL("WHERE asset_id = %s ORDER BY checked_at DESC, snapshot_id LIMIT %s"),
            (asset_id, checked_limit(limit)),
        )

    def get_latest_for_asset(self, asset_id: str) -> AssetQualitySnapshot:
        rows = self.list_for_asset(asset_id, limit=1)
        if not rows:
            raise EntityNotFoundError(f"No quality snapshot for {asset_id!r}")
        return rows[0]


class PostgresAuditTraceRepository(_Table[AuditTraceRecord]):
    table, key, model = "audit_traces", "trace_id", AuditTraceRecord
    json_columns = (
        "requested_domains",
        "effective_domains",
        "rag_revision_ids",
        "local_citation_ids",
    )

    def append(
        self, record: AuditTraceRecord, *, idempotency: IdempotencyRecord | None = None
    ) -> None:
        payload = None
        if idempotency is not None:
            entry = checked_record(idempotency, record.trace_id, record.principal_id, record.action)
            payload = Jsonb({"idempotency": entry.model_dump(mode="json")})
        self._insert(
            validate_audit(record), audit_payload=payload, concurrent_insert=payload is not None
        )

    def get_idempotency_record(self, trace_id: str) -> IdempotencyRecord | None:
        rows = self._rows(
            sql.SQL(
                "SELECT principal_id, action, audit_payload -> 'idempotency' AS idempotency FROM audit_traces WHERE trace_id = %s"
            ),
            (trace_id,),
        )
        if not rows:
            return None
        row = rows[0]
        return checked_record(row["idempotency"], trace_id, row["principal_id"], row["action"])

    def get_by_trace_id(self, trace_id: str) -> AuditTraceRecord:
        record = self._lookup(trace_id)
        if record is None:
            raise EntityNotFoundError(f"Missing audit trace {trace_id!r}")
        return record

    def list_recent(
        self,
        principal_id: str | None = None,
        limit: int = 50,
        *,
        domains: Sequence[str] | None = None,
    ) -> list[AuditTraceRecord]:
        if domains is not None:
            scope = Jsonb(scope_values(domains))
            return self._select(
                sql.SQL(
                    "WHERE (%s::text IS NULL OR principal_id = %s) AND effective_domains <> '[]'::jsonb AND effective_domains <@ %s AND requested_domains <@ %s ORDER BY created_at DESC, trace_id LIMIT %s"
                ),
                (principal_id, principal_id, scope, scope, checked_limit(limit)),
            )
        if principal_id is None:
            return self._select(
                sql.SQL("ORDER BY created_at DESC, trace_id LIMIT %s"), (checked_limit(limit),)
            )
        return self._select(
            sql.SQL("WHERE principal_id = %s ORDER BY created_at DESC, trace_id LIMIT %s"),
            (principal_id, checked_limit(limit)),
        )
