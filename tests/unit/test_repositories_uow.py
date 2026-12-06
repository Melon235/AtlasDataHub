"""Offline behavioral and SQL-contract tests for the seven control plane repositories."""

from collections import deque
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from psycopg import errors, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import DictRow, RowFactory, dict_row
from psycopg.types.json import Jsonb

from scripts.check_import_boundaries import check_repository
from services.control_plane.repositories.errors import (
    EntityConflictError,
    EntityNotFoundError,
    MissingDomainEpochError,
    PersistenceError,
    TransactionRequiredError,
)
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AssetType,
    AuditTraceRecord,
    ClearanceLevel,
    ColumnMaskingRule,
    DataAssetSpec,
    DomainSpec,
    QualityStatus,
    RbacPolicySpec,
    SemanticMetricSpec,
)

NOW = datetime(2026, 12, 3, 12, tzinfo=UTC)
INTERNAL = ClearanceLevel.INTERNAL
SALES = ("sales",)


def domain(key: str = "sales", *, active: bool = True) -> DomainSpec:
    return DomainSpec(
        domain_id=key,
        display_name=key,
        owner="owner",
        knowledge_dir_relpath=key,
        is_active=active,
        created_at=NOW,
        updated_at=NOW,
    )


def asset(
    key: str = "orders",
    domain_id: str = "sales",
    *,
    level: ClearanceLevel = INTERNAL,
    active: bool = True,
) -> DataAssetSpec:
    return DataAssetSpec(
        asset_id=key,
        domain_id=domain_id,
        asset_name=key,
        asset_type=AssetType.DERIVED_TABLE,
        classification=level,
        is_active=active,
        schema_columns=(ColumnMaskingRule(column_name="count", data_type="bigint"),),
        description="Monthly ORDERS 10%_net",
    )


def binding() -> AssetBindingSpec:
    return AssetBindingSpec(
        binding_id="orders-binding",
        asset_id="orders",
        domain_id="sales",
        derived_warehouse_table="derived.orders",
        masking_pushed_down=False,
    )


def metric() -> SemanticMetricSpec:
    return SemanticMetricSpec(
        metric_id="m1",
        domain_id="sales",
        metric_code="revenue",
        display_name="Revenue",
        sql_expression="sum(amount)",
        target_derived_table="derived.orders",
        governing_document_id="doc",
        governing_doc_version="v1",
        governing_doc_revision_id="r1",
        governing_doc_content_hash="12345678",
        citation_anchor_id="L1",
    )


def policy() -> RbacPolicySpec:
    return RbacPolicySpec(
        policy_id="p1",
        principal_match="role:ops",
        domain_id="sales",
        max_clearance=INTERNAL,
        allowed_assets=("orders",),
        denied_columns=("email",),
    )


def snapshot(key: str = "s1", offset: int = 0) -> AssetQualitySnapshot:
    return AssetQualitySnapshot(
        snapshot_id=key,
        asset_id="orders",
        domain_id="sales",
        quality_status=QualityStatus.PASS,
        row_count=12,
        null_rate=0.25,
        freshness_lag_seconds=3,
        masking_verified=True,
        checked_at=NOW + timedelta(seconds=offset),
    )


def audit(key: str, *, principal: str = "operator", offset: int = 0) -> AuditTraceRecord:
    trace = f"trace_{key}"
    return AuditTraceRecord(
        trace_id=trace,
        mcp_session_id=f"mcp_{trace}",
        principal_id=principal,
        action=key,
        status_code="OK",
        created_at=NOW + timedelta(seconds=offset),
        requested_domains=SALES,
        effective_domains=SALES,
        local_citation_ids=("L1",),
    )


@pytest.fixture
def uow() -> InMemoryControlPlaneUnitOfWork:
    return InMemoryControlPlaneUnitOfWork(InMemoryControlPlaneStore())


def test_domain_and_asset_catalog_scope_and_literal_search(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        uow.domains.create(domain())
        uow.domains.upsert(domain("finance"))
        uow.domains.create(domain("retired", active=False))
        assert [d.domain_id for d in uow.domains.list_domains()] == ["finance", "sales"]
        assert len(uow.domains.list_domains(False)) == 3
        assert uow.domains.bump_domain_epoch("sales") == 2
        uow.domains.upsert(domain().model_copy(update={"owner": "new"}))
        assert uow.domains.get_by_id("sales").owner == "new"
        assert uow.domains.get_domain_epochs((*SALES, *SALES)) == {"sales": 2}
        visible = asset()
        uow.data_assets.create(visible)
        uow.data_assets.upsert(asset("retired", active=False))
        uow.data_assets.create(asset("secret", level=ClearanceLevel.RESTRICTED))
        uow.data_assets.create(asset("elsewhere", "finance"))
        assert uow.data_assets.list_by_scope(SALES, INTERNAL) == [visible]
        assert len(uow.data_assets.list_by_scope(SALES, INTERNAL, False)) == 2
        assert uow.data_assets.list_by_scope((), INTERNAL) == []
        assert uow.data_assets.search_catalog("OrDeRs", SALES, INTERNAL) == [visible]
        assert uow.data_assets.search_catalog("%_", SALES, INTERNAL) == [visible]
        assert uow.data_assets.search_catalog("%_%", SALES, INTERNAL) == []
        assert uow.data_assets.search_catalog("", SALES, INTERNAL, 0) == []
        with pytest.raises(PersistenceError):
            uow.data_assets.search_catalog("", "wholesale-sales", INTERNAL)
        with pytest.raises(PersistenceError):
            uow.data_assets.search_catalog("", SALES, INTERNAL, -1)
        renamed = visible.model_copy(update={"asset_name": "orders new"})
        uow.data_assets.upsert(renamed)
        uow.commit()
    with uow:
        assert uow.data_assets.get_by_id("orders") == renamed


def test_bindings_preserve_all_candidates_and_mask_flags(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        uow.domains.create(domain())
        uow.data_assets.create(asset())
        first = binding()
        uow.asset_bindings.create(first)
        second = first.model_copy(update={"binding_id": "z"})
        uow.asset_bindings.upsert(second)
        assert uow.asset_bindings.find_by_derived_table("derived.orders") == [first, second]
        assert uow.asset_bindings.list_by_domains(("other",)) == []
        updated = second.model_copy(update={"masking_pushed_down": True})
        uow.asset_bindings.upsert(updated, audit=audit("binding"))
        assert uow.asset_bindings.get_by_id("z") == updated
        assert uow.asset_bindings.list_by_asset("orders") == [first, updated]
        assert uow.asset_bindings.list_by_domains(SALES) == [first, updated]


def test_metric_and_policy_scopes_updates_and_epochs(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        uow.domains.create(domain())
        uow.domains.create(domain("finance"))
        m, p = metric(), policy()
        uow.semantic_metrics.create(m, audit=audit("add_metric"))
        uow.rbac_policies.create(p, audit=audit("add_policy"))
        assert uow.domains.get_domain_epochs(SALES) == {"sales": 3}
        assert uow.semantic_metrics.get_by_code("sales", "revenue") == m
        assert uow.semantic_metrics.list_by_scope(SALES, INTERNAL) == [m]
        assert uow.semantic_metrics.list_by_scope(("finance",), INTERNAL) == []
        assert uow.semantic_metrics.list_by_scope(SALES, ClearanceLevel.PUBLIC_INTERNAL) == []
        assert uow.rbac_policies.list_for_principals(("role:ops",), SALES) == [p]
        assert uow.rbac_policies.list_for_principals(("other",), SALES) == []
        assert uow.rbac_policies.list_for_principals(("role:ops",), ("finance",)) == []
        new_m = m.model_copy(update={"domain_id": "finance", "sql_expression": "sum(net)"})
        new_p = p.model_copy(update={"is_active": False})
        uow.semantic_metrics.upsert(new_m, audit=audit("move_metric"))
        uow.rbac_policies.upsert(new_p, audit=audit("disable_policy"))
        assert uow.domains.get_domain_epochs(("sales", "finance")) == {"sales": 5, "finance": 2}
        assert uow.semantic_metrics.get_by_id("m1") == new_m
        with pytest.raises(EntityNotFoundError):
            uow.semantic_metrics.get_by_code("sales", "revenue")
        assert uow.rbac_policies.get_by_id("p1") == new_p
        assert uow.rbac_policies.list_for_principals(("role:ops",), SALES) == []
        assert uow.rbac_policies.list_for_principals(("role:ops",), SALES, False) == [new_p]
        assert len(uow.audit_traces.list_recent()) == 4


def test_append_only_history_and_audit_order(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        uow.domains.create(domain())
        uow.data_assets.create(asset())
        with pytest.raises(EntityNotFoundError):
            uow.asset_quality_snapshots.get_latest_for_asset("orders")
        older, newer = snapshot(), snapshot("s2", 10)
        uow.asset_quality_snapshots.append(newer)
        uow.asset_quality_snapshots.append(older)
        assert uow.asset_quality_snapshots.get_latest_for_asset("orders") == newer
        assert uow.asset_quality_snapshots.list_for_asset("orders", 1) == [newer]
        assert uow.asset_quality_snapshots.list_for_asset("other") == []
        with pytest.raises(EntityConflictError):
            uow.asset_quality_snapshots.append(older)
        a, b = audit("aaa"), audit("bbb", principal="other", offset=10)
        uow.audit_traces.append(b)
        uow.audit_traces.append(a)
        with pytest.raises(EntityConflictError):
            uow.audit_traces.append(a.model_copy(update={"status_code": "changed"}))
        with pytest.raises(PersistenceError):
            uow.audit_traces.append(a.model_copy(update={"mcp_session_id": b.mcp_session_id}))
        assert uow.audit_traces.get_by_trace_id(a.trace_id) == a
        assert uow.audit_traces.list_recent() == [b, a]
        assert uow.audit_traces.list_recent("operator", 1) == [a]
        uow.commit()


def test_constraint_parity_foreign_keys_and_unique_keys(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        with pytest.raises(EntityNotFoundError):
            uow.data_assets.create(asset())
        uow.domains.create(domain())
        with pytest.raises(EntityConflictError):
            uow.domains.create(domain())
        with pytest.raises(EntityNotFoundError):
            uow.asset_bindings.create(binding())
        with pytest.raises(EntityNotFoundError):
            uow.asset_quality_snapshots.append(snapshot())
        uow.data_assets.create(asset())
        uow.domains.create(domain("finance"))
        with pytest.raises(EntityConflictError):
            uow.asset_bindings.create(binding().model_copy(update={"domain_id": "finance"}))
        with pytest.raises(EntityConflictError):
            uow.data_assets.upsert(asset().model_copy(update={"asset_id": "different"}))
        uow.semantic_metrics.create(metric(), audit=audit("new"))
        with pytest.raises(EntityConflictError):
            uow.semantic_metrics.upsert(
                metric().model_copy(update={"metric_id": "different"}), audit=audit("dup")
            )
        with pytest.raises(EntityNotFoundError):
            uow.rbac_policies.create(
                policy().model_copy(update={"domain_id": "absent"}), audit=audit("rbac")
            )
        assert uow.domains.get_domain_epochs(SALES) == {"sales": 2}
        assert uow.audit_traces.list_recent() == [audit("new")]


def test_epochs_fail_closed(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        uow.domains.create(domain())
        with pytest.raises(MissingDomainEpochError):
            uow.domains.get_domain_epochs(("sales", "absent"))
        with pytest.raises(MissingDomainEpochError):
            uow.domains.bump_domain_epoch("absent")
        with pytest.raises(MissingDomainEpochError):
            uow.domains.upsert(domain().model_copy(update={"domain_epoch": 0}))


def test_unhandled_error_rolls_back_every_table(uow: ControlPlaneUnitOfWork) -> None:
    with pytest.raises(RuntimeError, match="cancelled"), uow:
        uow.domains.create(domain())
        uow.data_assets.create(asset())
        uow.asset_bindings.create(binding())
        uow.semantic_metrics.create(metric(), audit=audit("metric"))
        uow.rbac_policies.create(policy(), audit=audit("policy"))
        uow.asset_quality_snapshots.append(snapshot())
        raise RuntimeError("cancelled")
    with uow:
        assert uow.domains.list_domains() == []
        assert uow.data_assets.list_by_scope(SALES, INTERNAL) == []
        assert uow.asset_bindings.list_by_asset("orders") == []
        assert uow.semantic_metrics.list_by_scope(SALES, INTERNAL) == []
        assert uow.rbac_policies.list_for_principals(("role:ops",), SALES) == []
        assert uow.asset_quality_snapshots.list_for_asset("orders") == []
        assert uow.audit_traces.list_recent() == []


def test_move_asset_audit_failure_then_success(uow: ControlPlaneUnitOfWork) -> None:
    with uow:
        uow.domains.create(domain())
        uow.domains.create(domain("finance"))
        uow.data_assets.create(asset())
        uow.asset_bindings.create(binding())
        uow.asset_quality_snapshots.append(snapshot())
        uow.audit_traces.append(audit("existing"))
        uow.commit()
    moved = asset(domain_id="finance")
    with uow:
        with pytest.raises(PersistenceError):
            uow.data_assets.upsert(moved)
        with pytest.raises(EntityConflictError):
            uow.data_assets.upsert(moved, audit=audit("existing"))
        assert uow.data_assets.get_by_id("orders") == asset()
        assert uow.asset_bindings.get_by_id("orders-binding") == binding()
        assert uow.domains.get_domain_epochs(("sales", "finance")) == {"sales": 1, "finance": 1}
        uow.data_assets.upsert(moved, audit=audit("move"))
        uow.commit()
    with uow:
        assert uow.domains.get_domain_epochs(("sales", "finance")) == {"sales": 2, "finance": 2}
        assert uow.data_assets.get_by_id("orders") == moved
        assert uow.asset_bindings.list_by_domains(SALES) == []
        assert uow.asset_bindings.get_by_id("orders-binding").domain_id == "finance"
        assert uow.asset_quality_snapshots.get_latest_for_asset("orders").domain_id == "sales"
        assert uow.audit_traces.get_by_trace_id("trace_move") == audit("move")


def test_memory_concurrent_snapshot_rejects_lost_updates() -> None:
    store = InMemoryControlPlaneStore()
    a, b = InMemoryControlPlaneUnitOfWork(store), InMemoryControlPlaneUnitOfWork(store)
    with a, b:
        a.domains.create(domain())
        a.commit()
        assert b.domains.list_domains() == []
        b.domains.create(domain("finance"))
        with pytest.raises(EntityConflictError):
            b.commit()
    with b:
        assert b.domains.list_domains() == [domain()]


def test_memory_explicit_rollback_default_rollback_and_stale_handle(
    uow: ControlPlaneUnitOfWork,
) -> None:
    with pytest.raises(TransactionRequiredError):
        uow.domains.list_domains()
    with uow:
        old = uow.domains
        old.create(domain())
    with uow:
        assert uow.domains.list_domains() == []
        with pytest.raises(TransactionRequiredError):
            old.list_domains()
        uow.domains.create(domain())
        uow.rollback()
        with pytest.raises(TransactionRequiredError):
            uow.commit()
    with uow:
        assert uow.domains.list_domains() == []


class FakeConnection:
    """Records driver calls and supplies the next result set when a cursor fetches."""

    def __init__(self) -> None:
        self.autocommit = False
        self.info = self
        self.transaction_status = TransactionStatus.IDLE
        self.calls: list[tuple[str, Sequence[object]]] = []
        self.results: deque[list[DictRow]] = deque()
        self.commits = self.rollbacks = 0
        self.savepoints: list[str] = []
        self.failure: psycopg.Error | None = None
        self.fail_on_statement = ""
        self.fail_commit = False

    @contextmanager
    def cursor(self, *, row_factory: RowFactory[DictRow]) -> Iterator["FakeConnection"]:
        assert row_factory is dict_row
        yield self

    def execute(self, query: sql.Composed | sql.SQL, params: Sequence[object], /) -> None:
        statement = query.as_string()
        self.calls.append((statement, params))
        assert statement.count("%s") == len(params)
        if self.failure is not None and self.fail_on_statement in statement:
            self.transaction_status = TransactionStatus.INERROR
            raise self.failure
        self.transaction_status = TransactionStatus.INTRANS

    def fetchall(self) -> list[DictRow]:
        return self.results.popleft()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        assert self.transaction_status == TransactionStatus.INTRANS
        self.savepoints.append("open")
        try:
            yield
        except BaseException:
            self.transaction_status = TransactionStatus.INTRANS
            self.savepoints.append("revert")
            raise
        else:
            self.savepoints.append("release")

    def commit(self) -> None:
        if self.fail_commit:
            raise errors.SerializationFailure()
        self.commits += 1
        self.transaction_status = TransactionStatus.IDLE

    def rollback(self) -> None:
        self.rollbacks += 1
        self.transaction_status = TransactionStatus.IDLE


def _inserted(conn: FakeConnection, table: str, fields: Sequence[str]) -> dict[str, object]:
    statement, params = next(
        (q, p) for q, p in reversed(conn.calls) if q.startswith(f'INSERT INTO "{table}"')
    )
    assert all(f'"{field}"' in statement for field in fields)
    assert all(value not in statement for value in ("O'Reilly", "trace_pgmetric", "derived.orders"))
    return dict(zip(fields, params, strict=True))


def test_postgres_seven_table_writes_and_jsonb_round_trip() -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        d = domain().model_copy(update={"owner": "O'Reilly"})
        uow.domains.create(d)
        values = _inserted(conn, "domains", list(DomainSpec.model_fields))
        assert values["owner"] == "O'Reilly"
        conn.results.append([values])
        assert uow.domains.get_by_id("sales") == d
        a = asset()
        uow.data_assets.create(a)
        values = _inserted(conn, "data_assets", list(DataAssetSpec.model_fields))
        columns = values["schema_columns"]
        assert isinstance(columns, Jsonb)
        assert columns.obj == [a.schema_columns[0].model_dump(mode="json")]
        conn.results.append([{**values, "schema_columns": columns.obj}])
        assert uow.data_assets.get_by_id("orders") == a
        conn.results.append([a.model_dump(mode="json")])
        uow.asset_bindings.create(binding())
        assert (
            _inserted(conn, "asset_bindings", list(AssetBindingSpec.model_fields))[
                "masking_pushed_down"
            ]
            is False
        )
        conn.results.append([{"domain_epoch": 2}])
        uow.semantic_metrics.create(metric(), audit=audit("pgmetric"))
        values = _inserted(conn, "semantic_metrics", list(SemanticMetricSpec.model_fields))
        assert values["governing_doc_content_hash"] == "12345678"
        conn.results.append([values])
        assert uow.semantic_metrics.get_by_code("sales", "revenue") == metric()
        assert conn.calls[-1][1] == ("sales", "revenue")
        conn.results.append([{"domain_epoch": 3}])
        uow.rbac_policies.create(policy(), audit=audit("pgpolicy"))
        values = _inserted(conn, "rbac_policies", list(RbacPolicySpec.model_fields))
        assert isinstance(values["denied_columns"], Jsonb)
        assert values["denied_columns"].obj == ["email"]
        uow.asset_quality_snapshots.append(snapshot())
        assert (
            _inserted(conn, "asset_quality_snapshots", list(AssetQualitySnapshot.model_fields))[
                "row_count"
            ]
            == 12
        )
        rec = audit("pgtrace")
        uow.audit_traces.append(rec)
        values = _inserted(conn, "audit_traces", list(AuditTraceRecord.model_fields))
        for name in (
            "requested_domains",
            "effective_domains",
            "rag_revision_ids",
            "local_citation_ids",
        ):
            wrapped = values[name]
            assert isinstance(wrapped, Jsonb)
            values[name] = wrapped.obj
        assert "ON CONFLICT" not in conn.calls[-1][0]
        conn.results.append([values])
        assert uow.audit_traces.get_by_trace_id(rec.trace_id) == rec
        assert conn.commits == conn.rollbacks == 0
        assert conn.savepoints == ["open", "release"] * 2
        uow.commit()
    assert (conn.commits, conn.rollbacks) == (1, 0)
    assert not conn.results


def test_postgres_catalog_scope_and_literal_query_parameters() -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        for _ in range(4):
            conn.results.append([])
        query = "O'Reilly_50%!"
        assert uow.data_assets.search_catalog(query, SALES, INTERNAL, 7) == []
        statement, params = conn.calls[-1]
        assert query not in statement
        assert "(asset_name || ' ' || description) ILIKE %s" in statement
        assert "AND is_active" in statement
        assert params == (["sales"], ["PUBLIC_INTERNAL", "INTERNAL"], "%O'Reilly!_50!%!!%", 7)
        uow.data_assets.list_by_scope(SALES, INTERNAL, False)
        uow.semantic_metrics.list_by_scope(SALES, INTERNAL)
        for statement, params in conn.calls[-3:]:
            assert "domain_id = ANY(%s) AND classification = ANY(%s)" in statement
            assert list(params[:2]) == [["sales"], ["PUBLIC_INTERNAL", "INTERNAL"]]
        uow.rbac_policies.list_for_principals(("role:ops",), (), True)
        assert conn.calls[-1][1] == (["role:ops"], [], False)
    assert (conn.commits, conn.rollbacks) == (0, 1)


@pytest.mark.parametrize("bad_epoch", [None, 0, -1])
def test_postgres_epochs_reject_invalid_or_missing_rows(bad_epoch: int | None) -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        conn.results.append([{"domain_id": "sales", "domain_epoch": bad_epoch}])
        with pytest.raises(MissingDomainEpochError):
            uow.domains.get_domain_epochs(SALES)
        conn.results.append([{"domain_id": "sales", "domain_epoch": 2}])
        with pytest.raises(MissingDomainEpochError):
            uow.domains.get_domain_epochs(("sales", "finance"))
        conn.results.append([])
        with pytest.raises(MissingDomainEpochError):
            uow.domains.bump_domain_epoch("absent")
        assert "domain_epoch = domain_epoch + 1" in conn.calls[-1][0]


def test_postgres_move_uses_one_outer_transaction_and_both_epochs() -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        conn.results.extend(
            [[asset().model_dump(mode="json")], [{"domain_epoch": 2}], [{"domain_epoch": 2}]]
        )
        uow.data_assets.upsert(asset(domain_id="finance"), audit=audit("move"))
        updates = [params for stmt, params in conn.calls if stmt.startswith("UPDATE domains")]
        assert updates == [("finance",), ("sales",)]
        assert any(
            stmt.startswith("UPDATE asset_bindings") and params == ("finance", "orders")
            for stmt, params in conn.calls
        )
        assert 'ON CONFLICT ("asset_id") DO UPDATE' in conn.calls[2][0]
        assert conn.calls[-1][0].startswith('INSERT INTO "audit_traces"')
        assert conn.savepoints == ["open", "release"]
        assert conn.commits == conn.rollbacks == 0
        uow.commit()
    assert conn.commits == 1


def test_postgres_uow_exceptions_and_explicit_rollback() -> None:
    conn = FakeConnection()
    uow = PostgresControlPlaneUnitOfWork(conn)
    with pytest.raises(TransactionRequiredError):
        uow.domains.create(domain())
    with pytest.raises(RuntimeError, match="cancelled"), uow:
        uow.domains.create(domain())
        raise RuntimeError("cancelled")
    with uow:
        with pytest.raises(TransactionRequiredError):
            with uow:
                pytest.fail("nested transaction accepted")
        stale = uow.domains
        uow.rollback()
    with uow:
        with pytest.raises(TransactionRequiredError):
            stale.create(domain())
        conn.fail_commit = True
        with pytest.raises(EntityConflictError):
            uow.commit()
        with pytest.raises(TransactionRequiredError):
            uow.domains.create(domain())
    assert (conn.commits, conn.rollbacks) == (0, 3)
    conn.autocommit = True
    with pytest.raises(TransactionRequiredError), uow:
        pytest.fail("autocommit connection accepted")
    conn.autocommit = False
    conn.transaction_status = TransactionStatus.INTRANS
    with pytest.raises(TransactionRequiredError), uow:
        pytest.fail("borrowed someone else's transaction")
    assert conn.rollbacks == 3


@pytest.mark.parametrize(
    ("db_error", "expected"),
    [
        (errors.UniqueViolation(), EntityConflictError),
        (errors.ForeignKeyViolation(), EntityNotFoundError),
        (errors.QueryCanceled(), PersistenceError),
    ],
)
def test_postgres_translates_errors_and_rejects_aborted_commit(
    db_error: psycopg.Error, expected: type[PersistenceError]
) -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        conn.failure = db_error
        with pytest.raises(expected) as caught:
            uow.audit_traces.append(audit("pgtrace"))
        assert caught.value.__cause__ is db_error
        with pytest.raises(TransactionRequiredError):
            uow.commit()
    assert (conn.commits, conn.rollbacks) == (0, 1)


def test_repository_transaction_call_gate(tmp_path: Path) -> None:
    package = tmp_path / "services/control_plane/repositories"
    package.mkdir(parents=True)
    (package / "uow.py").write_text("def finish(conn):\n    conn.commit()\n")
    memory = package / "memory.py"
    memory.write_text(
        "class InMemoryControlPlaneUnitOfWork:\n    def close(self):\n        self.rollback()\n"
    )
    repo = package / "postgres.py"
    repo.write_text("def store(conn):\n    conn.execute('SELECT 1')\n")
    assert check_repository(tmp_path) == []
    repo.write_text("def store(conn):\n    conn.commit()\n    conn.rollback()\n")
    memory.write_text(
        memory.read_text() + "class Repo:\n    def bad(self):\n        self.commit()\n"
    )
    violations = check_repository(tmp_path)
    assert [(Path(v.path).name, v.line) for v in violations] == [
        ("memory.py", 6),
        ("postgres.py", 2),
        ("postgres.py", 3),
    ]
    assert ".commit()" in violations[1].message
    assert ".rollback()" in violations[2].message


def test_postgres_domain_upsert_preserves_stored_epoch_and_closes_insert_race() -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        # If a concurrent writer inserts this key after our lookup, plain INSERT
        # must conflict rather than replacing an entity whose old domain we never read.
        conn.results.append([])
        uow.domains.upsert(domain())
        assert conn.calls[-2][0].endswith("FOR UPDATE")
        assert "ON CONFLICT" not in conn.calls[-1][0]
        conn.results.append([domain().model_copy(update={"domain_epoch": 9}).model_dump()])
        uow.domains.upsert(domain().model_copy(update={"owner": "O'Reilly"}))
        updates = conn.calls[-1][0].split("DO UPDATE SET ", 1)[1]
        assert '"owner" = EXCLUDED."owner"' in updates
        assert "domain_epoch" not in updates and "created_at" not in updates
        row = domain().model_dump()
        del row["domain_epoch"]
        conn.results.append([row])
        with pytest.raises(MissingDomainEpochError):
            uow.domains.get_by_id("sales")


def test_postgres_late_audit_conflict_reverts_governance_savepoint() -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        conn.results.append([{"domain_epoch": 2}])
        conn.failure = errors.UniqueViolation()
        conn.fail_on_statement = 'INSERT INTO "audit_traces"'
        with pytest.raises(EntityConflictError):
            uow.semantic_metrics.create(metric(), audit=audit("duplicated"))
        assert any(q.startswith("UPDATE domains") for q, _ in conn.calls)
        assert conn.savepoints == ["open", "revert"]
        assert (conn.commits, conn.rollbacks) == (0, 0)
        uow.commit()
    assert conn.commits == 1
