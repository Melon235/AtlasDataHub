"""Offline governance, DDL and concurrency contracts for shadow publication."""

import re
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from threading import Barrier, Condition, Event
from typing import Any, Self

import psycopg
import pytest
from psycopg import sql
from psycopg.pq import TransactionStatus
from pydantic import ValidationError

from scripts.check_import_boundaries import check_repository
from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ColumnMaskingRule,
    MaskingStrategy,
    Principal,
    PrincipalType,
    QualityStatus,
)
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ConcurrencyRetryPolicy,
)
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
    ShadowSwapQualityThresholds,
    ShadowSwapRequest,
    ShadowSwapService,
    WarehouseSwapOperations,
    evaluate_shadow_swap_quality_gate,
    staging_quality_seal,
)
from services.warehouse.shadow_swap import (
    InMemoryWarehouseShadowSwapper,
    PostgresWarehouseShadowSwapper,
)
from tests.unit.test_repositories_uow import asset, audit, binding, domain, snapshot

LIVE = "derived.orders"
STAGE = "staging_derived.batch"
TRACE = "trace_swap01"
WRITER = Principal(
    principal_id="pipeline",
    subject="pipeline",
    roles=("pipeline_worker",),
    authorized_domains=("sales",),
    clearance=ClearanceLevel.INTERNAL,
)


def request(version: int = 2) -> ShadowSwapRequest:
    return ShadowSwapRequest(
        asset_id="orders",
        domain_id="sales",
        binding_id="binding",
        target_derived_table=LIVE,
        staging_table=STAGE,
        quality_snapshot=snapshot(f"quality_{version}").model_copy(update={"null_rate": 0.02}),
    )


class Harness:
    def __init__(self) -> None:
        self.store = InMemoryControlPlaneStore()
        self.swaps = 0

        def count() -> None:
            self.swaps += 1

        self.w = InMemoryWarehouseShadowSwapper(on_before_swap=count)
        self.delays: list[float] = []
        self.service = ShadowSwapService(
            self.uow,
            self.w,
            ConcurrencyRetryPolicy(max_attempts=3),
            sleep_fn=self.delays.append,
            jitter_fn=lambda d: d,
        )
        with self.uow() as u:
            u.domains.create(domain())
            u.domains.create(domain("hr"))
            u.data_assets.create(asset())
            u.data_assets.create(asset("foreign", "hr"))
            u.commit()
        self.w.put_live_table(LIVE, ("v",), [(1,)])
        self.stage(2)

    def uow(self) -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(self.store)

    def stage(self, version: int) -> None:
        self.w.put_staging_table(
            STAGE,
            ("v",),
            [(version,)] * 12,
            quality_seal=staging_quality_seal(asset(), request(version)),
        )

    def epoch(self) -> int:
        with self.uow() as u:
            return u.domains.get_domain_epochs(("sales",))["sales"]


@pytest.fixture
def h() -> Harness:
    return Harness()


def test_publish_new_changed_and_identical_binding_once_per_generation(h: Harness) -> None:
    for v in (2, 3, 4):
        h.stage(v)
        r = request(v).model_copy(update={"raw_source_ref": None if v == 2 else "source"})
        result = h.service.execute_swap(WRITER, r, f"trace_gen{v}")
        out = result.entity
        assert not result.idempotent_replay and (
            out.previous_domain_epoch,
            out.new_domain_epoch,
        ) == (v - 1, v)
        assert h.epoch() == v and h.w.list_live_tables() == (LIVE,)
        assert out.retired_table and out.retired_table.startswith("staging_derived.orders__prev_")
        assert h.w.read_live_table(LIVE) == (("v",), ((v,),) * 12)
        with h.uow() as u:
            assert (
                u.asset_bindings.get_by_id("binding") == out.binding
                and out.binding.masking_pushed_down
            )
            assert r.quality_snapshot in u.asset_quality_snapshots.list_for_asset("orders")
            record = u.audit_traces.get_by_trace_id(result.trace_id)
            assert (record.action, record.status_code, record.web_invoked) == (
                "shadow_table_swap",
                "OK",
                False,
            )
            stored = u.audit_traces.get_idempotency_record(result.trace_id)
            assert stored and stored.response_entity == out.model_dump(mode="json")


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("masking_verified", False, "MASKING_NOT_VERIFIED"),
        *(
            ("quality_status", s, "QUALITY_STATUS_NOT_PASS")
            for s in (QualityStatus.WARN, QualityStatus.UNKNOWN, QualityStatus.FAIL)
        ),
        ("row_count", 0, "EMPTY_STAGING_TABLE"),
        ("null_rate", 0.06, "NULL_RATE_EXCEEDED"),
        ("freshness_lag_seconds", 3601, "FRESHNESS_LAG_EXCEEDED"),
        ("staging_table", "staging_derived.pg_bad", "INVALID_SHADOW_TABLE_NAME"),
        ("target_derived_table", "raw_restricted.private", "INVALID_SHADOW_TABLE_NAME"),
        ("target_derived_table", "derived.pg_objects", "INVALID_SHADOW_TABLE_NAME"),
        ("staging_table", "staging_derived.bad;", "INVALID_SHADOW_TABLE_NAME"),
        ("staging_table", "staging_derived." + "a" * 64, "INVALID_SHADOW_TABLE_NAME"),
    ],
)
def test_gate_audits_before_ddl(h: Harness, field: str, value: object, reason: str) -> None:
    data = request().model_dump()
    if field in data:
        data[field] = value
    else:
        data["quality_snapshot"][field] = value
    with pytest.raises(QualityGateFailedError, match=f"^{reason}$"):
        h.service.execute_swap(WRITER, data, TRACE)
    with h.uow() as u:
        rec = u.audit_traces.get_by_trace_id(TRACE)
        assert (rec.action, rec.status_code, rec.web_invoked) == (
            "shadow_table_swap_blocked",
            reason,
            False,
        )
        assert not u.asset_quality_snapshots.list_for_asset(
            "orders"
        ) and not u.asset_bindings.list_by_asset("orders")
        with pytest.raises(IdempotencyConflictError):
            u.audit_traces.get_idempotency_record(TRACE)
    assert h.swaps == 0 and h.epoch() == 1 and h.w.read_live_table(LIVE)[1] == ((1,),)


@pytest.mark.parametrize("other_name", ['"Derived"."Orders"', "ORDERS"])
def test_collision_with_hidden_owner_is_audited(h: Harness, other_name: str) -> None:
    with h.uow() as u:
        u.asset_bindings.create(
            binding().model_copy(
                update={
                    "domain_id": "hr",
                    "asset_id": "foreign",
                    "derived_warehouse_table": other_name,
                }
            )
        )
        u.commit()
    with pytest.raises(QualityGateFailedError, match="^PHYSICAL_TABLE_COLLISION$"):
        h.service.execute_swap(WRITER, request(), TRACE)
    with h.uow() as u:
        assert u.audit_traces.get_by_trace_id(TRACE).status_code == "PHYSICAL_TABLE_COLLISION"
    assert h.swaps == 0 and h.epoch() == 1


def test_gate_legacy_sensitive_metadata_and_thresholds() -> None:
    column = ColumnMaskingRule(column_name="id", data_type="text").model_copy(
        update={"is_sensitive": True, "masking_strategy": MaskingStrategy.NONE}
    )
    with pytest.raises(QualityGateFailedError, match="^SENSITIVE_COLUMN_UNMASKED$"):
        evaluate_shadow_swap_quality_gate(
            asset().model_copy(update={"schema_columns": (column,)}), request()
        )
    for bad in (
        {"require_masking_verified": False},
        {"allowed_quality_statuses": ()},
        {"allowed_quality_statuses": ("UNKNOWN",)},
        {"allowed_quality_statuses": ("FAIL",)},
    ):
        with pytest.raises(ValidationError):
            ShadowSwapQualityThresholds.model_validate(bad)
    with pytest.raises(ValidationError):
        ShadowSwapRequest.model_validate(request().model_dump() | {"asset_id": "mismatch"})
    allowed = request().model_copy(
        update={
            "thresholds": ShadowSwapQualityThresholds(
                allowed_quality_statuses=(QualityStatus.WARN,)
            ),
            "quality_snapshot": request().quality_snapshot.model_copy(
                update={"quality_status": QualityStatus.WARN}
            ),
        }
    )
    evaluate_shadow_swap_quality_gate(asset(), allowed)


@pytest.mark.parametrize("denial", ["role", "domain", "binding", "column", "inactive"])
def test_caller_authorization_precedes_physical_swap(h: Harness, denial: str) -> None:
    p = WRITER
    with h.uow() as u:
        if denial == "role":
            p = p.model_copy(update={"roles": (), "principal_type": PrincipalType.PIPELINE_WORKER})
        elif denial == "domain":
            p = p.model_copy(update={"authorized_domains": ("hr",)})
        elif denial == "binding":
            u.asset_bindings.create(
                binding().model_copy(
                    update={"binding_id": "binding", "asset_id": "foreign", "domain_id": "hr"}
                )
            )
        elif denial == "column":
            a = asset()
            u.data_assets.upsert(
                a.model_copy(
                    update={
                        "schema_columns": (
                            a.schema_columns[0].model_copy(
                                update={"classification": ClearanceLevel.RESTRICTED}
                            ),
                        )
                    }
                ),
                audit=audit("classify"),
            )
        else:
            u.domains.upsert(domain(active=False), audit=audit("inactive"))
        u.commit()
    epoch = h.epoch()
    with pytest.raises(AuthorizationDeniedError):
        h.service.execute_swap(p, request(), TRACE)
    assert h.swaps == 0 and h.epoch() == epoch


def test_trace_replay_conflict_and_revocation(h: Harness) -> None:
    first = h.service.execute_swap(WRITER, request(), TRACE)
    again = h.service.execute_swap(WRITER, request(), TRACE)
    assert again.idempotent_replay and again.entity == first.entity
    with pytest.raises(IdempotencyConflictError):
        h.service.execute_swap(WRITER, request(3), TRACE)
    with pytest.raises(IdempotencyConflictError):
        h.service.execute_swap(
            WRITER.model_copy(update={"principal_id": "another"}), request(), TRACE
        )
    with h.uow() as u:
        u.data_assets.upsert(asset(level=ClearanceLevel.RESTRICTED), audit=audit("revoke"))
        u.commit()
    with pytest.raises(AuthorizationDeniedError):
        h.service.execute_swap(WRITER, request(), TRACE)
    assert h.swaps == 1 and not h.delays


def test_concurrent_idempotency_across_services(h: Harness) -> None:
    start = Barrier(8, timeout=5)

    def issue(_: int) -> tuple[bool, str]:
        svc = ShadowSwapService(h.uow, h.w)
        start.wait()
        res = svc.execute_swap(WRITER, request(), TRACE)
        return res.idempotent_replay, res.entity.swap_token

    with ThreadPoolExecutor(8) as pool:
        responses = list(pool.map(issue, range(8)))
    assert sum(r for r, _ in responses) == 7 and len({t for _, t in responses}) == 1
    assert h.swaps == 1 and h.epoch() == 2


@pytest.mark.parametrize("failure", ["permanent", "retry", "exhausted", "compensation", "lost_ack"])
def test_commit_failure_recovery(h: Harness, monkeypatch: pytest.MonkeyPatch, failure: str) -> None:
    original = InMemoryControlPlaneUnitOfWork.commit
    attempts = 0

    def commit(u: InMemoryControlPlaneUnitOfWork) -> None:
        nonlocal attempts
        attempts += 1
        if failure in ("retry", "exhausted"):
            if attempts < 3 or failure == "exhausted":
                raise ConcurrentWriteConflictError()
        elif failure == "lost_ack":
            original(u)
            raise PersistenceError()
        else:
            raise PersistenceError()
        original(u)

    monkeypatch.setattr(InMemoryControlPlaneUnitOfWork, "commit", commit)
    if failure == "compensation":

        def broken(_: object) -> None:
            raise RuntimeError("internal")

        monkeypatch.setattr(h.w, "rollback_swap", broken)
    if failure in ("retry", "lost_ack"):
        res = h.service.execute_swap(WRITER, request(), TRACE)
        assert not res.idempotent_replay
        assert h.service.execute_swap(WRITER, request(), TRACE).idempotent_replay
        assert res.entity.new_domain_epoch == 2 and h.w.read_live_table(LIVE)[1] == ((2,),) * 12
    else:
        if failure == "compensation":
            with pytest.raises(ShadowSwapError, match="^COMPENSATION_REQUIRED$"):
                h.service.execute_swap(WRITER, request(), TRACE)
        else:
            with pytest.raises(
                ConcurrentWriteConflictError if failure == "exhausted" else PersistenceError
            ):
                h.service.execute_swap(WRITER, request(), TRACE)
            assert h.w.read_live_table(LIVE)[1] == ((1,),)
        with h.uow() as u:
            assert not u.asset_quality_snapshots.list_for_asset(
                "orders"
            ) and not u.asset_bindings.list_by_asset("orders")
            assert u.audit_traces.get_idempotency_record(TRACE) is None
        assert h.epoch() == 1
    assert h.swaps == 1 and len(h.delays) == (2 if failure in ("retry", "exhausted") else 0)


def test_foreign_binding_added_during_swap_rechecked_and_undone(h: Harness) -> None:
    def compete() -> None:
        with h.uow() as u:
            u.asset_bindings.create(
                binding().model_copy(
                    update={
                        "asset_id": "foreign",
                        "domain_id": "hr",
                        "derived_warehouse_table": "ORDERS",
                    }
                )
            )
            u.commit()

    h.w.on_after_swap = compete
    with pytest.raises(QualityGateFailedError, match="^PHYSICAL_TABLE_COLLISION$"):
        h.service.execute_swap(WRITER, request(), TRACE)
    assert h.epoch() == 1 and h.w.read_live_table(LIVE)[1] == ((1,),)
    with h.uow() as u:
        assert u.audit_traces.get_by_trace_id(TRACE).action == "shadow_table_swap_blocked"


def test_readers_observe_only_whole_generations(
    h: Harness, record_property: Callable[[str, object], None]
) -> None:
    # Readers continue sampling while the writer publishes; each generation must
    # be seen by every reader before the writer advances the next one.
    h.w.put_live_table(LIVE, ("v1", "check"), [(1, 10)] * 12)
    start = Barrier(21, timeout=8)
    stop = Event()
    cv = Condition()
    observations: dict[int, set[int]] = {i: set() for i in range(1, 5)}

    def read(reader: int) -> int:
        count = 0
        seen = set()
        start.wait()
        while not stop.is_set():
            columns, rows = h.w.read_live_table(LIVE)
            v = rows[0][0]
            assert columns == (f"v{v}", "check") and rows == ((v, v * 10),) * 12
            assert h.w.list_live_tables() == (LIVE,)
            count += 1
            if v not in seen:
                seen.add(v)
                with cv:
                    observations[v].add(reader)
                    cv.notify_all()
        return count

    def observed(v: int) -> None:
        with cv:
            assert cv.wait_for(lambda: len(observations[v]) == 20, timeout=8)

    with ThreadPoolExecutor(20) as pool:
        tasks = [pool.submit(read, i) for i in range(20)]
        try:
            start.wait()
            observed(1)
            for v in (2, 3, 4):
                h.w.put_staging_table(
                    STAGE,
                    (f"v{v}", "check"),
                    [(v, 10 * v)] * 12,
                    quality_seal=staging_quality_seal(asset(), request(v)),
                )
                if v == 3:
                    bad = request(v).model_dump()
                    bad["quality_snapshot"]["masking_verified"] = False
                    with pytest.raises(QualityGateFailedError):
                        h.service.execute_swap(WRITER, bad, "trace_mixed_block")
                h.service.execute_swap(WRITER, request(v), f"trace_mixed_{v}")
                observed(v)
        finally:
            stop.set()
        counts = [task.result(timeout=5) for task in tasks]
    assert min(counts) >= 4 and h.epoch() == 4 and h.swaps == 3
    record_property("completed_reads", sum(counts))


def test_stale_rollback_and_immutable_cells(h: Harness) -> None:
    payload = {"value": [1]}
    h.w.put_staging_table(STAGE, ("p",), [(payload,)])
    old = h.w.atomic_swap(staging_table=STAGE, target_derived_table=LIVE, swap_token="one")
    payload["value"].append(2)
    assert h.w.read_live_table(LIVE)[1][0][0]["value"] == (1,)
    h.stage(3)
    h.w.atomic_swap(staging_table=STAGE, target_derived_table=LIVE, swap_token="two")
    with pytest.raises(ShadowSwapError, match="^COMPENSATION_REQUIRED$"):
        h.w.rollback_swap(old)
    assert h.w.read_live_table(LIVE)[1] == ((3,),) * 12


class FakeWriter:
    def __init__(
        self,
        tables: dict[str, int],
        *,
        user: str = "writer",
        database: str = "warehouse",
        auto: bool = False,
        failure: Exception | None = None,
    ) -> None:
        self.tables = tables
        self.pending = tables.copy()
        self.info = self
        self.autocommit = auto
        self.transaction_status = TransactionStatus.IDLE
        self.identity = (database, user, user, "off")
        self.failure = failure
        self.row: tuple[Any, ...] | None = None
        self.commands: list[tuple[str, Sequence[object] | None]] = []
        self.closed = False
        self.rollbacks = self.commits = 0

    @contextmanager
    def cursor(self) -> Iterator[Self]:
        yield self

    def execute(
        self, query: sql.SQL | sql.Composed, params: Sequence[object] | None = None, /
    ) -> None:
        text = query.as_string(None)
        self.commands.append((text, params))
        self.row = None
        if text.startswith("SELECT current_database"):
            self.row = self.identity
        elif text.startswith("SELECT c.oid"):
            assert params is not None
            oid = self.pending.get(".".join(str(v) for v in params))
            self.row = None if oid is None else (oid, "r", False)
        elif text.startswith("SELECT EXISTS"):
            self.row = (True,)
        elif text.startswith("ALTER TABLE"):
            names = re.findall(r'"([a-z_0-9]+)"', text)
            assert len(names) == 3 and all(len(n.encode()) <= 63 for n in names)
            source = ".".join(names[:2])
            dest = ".".join((names[2], names[1]) if "SET SCHEMA" in text else (names[0], names[2]))
            assert dest not in self.pending
            self.pending[dest] = self.pending.pop(source)
            if self.failure:
                raise self.failure

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row

    def commit(self) -> None:
        self.tables.clear()
        self.tables.update(self.pending)
        self.commits += 1

    def rollback(self) -> None:
        self.pending = self.tables.copy()
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize(
    "base,stage", [("orders", "batch"), ("orders", "orders"), ("a" * 63, "b" * 63)]
)
def test_pg_forward_and_reverse_ddl(base: str, stage: str) -> None:
    live, staging = "derived." + base, "staging_derived." + stage
    tables = {live: 1, staging: 2}
    calls = []

    def connect() -> FakeWriter:
        conn = FakeWriter(tables)
        calls.append(conn)
        return conn

    adapter = PostgresWarehouseShadowSwapper(connect)
    receipt = adapter.atomic_swap(
        staging_table=staging, target_derived_table=live, swap_token="a" * 32
    )
    assert receipt.retired_table and len(receipt.retired_table.split(".")[1]) <= 63
    assert tables == {live: 2, receipt.retired_table: 1}
    conn = calls[0]
    assert conn.closed and conn.rollbacks == 0
    commands = [q for q, _ in conn.commands]
    assert commands[:3] == [
        "SET LOCAL lock_timeout = '2000ms'",
        "SET LOCAL statement_timeout = '5000ms'",
        "SET LOCAL search_path TO pg_catalog, pg_temp",
    ]
    assert (
        sum("pg_advisory_lock" in q and "%s" in q and bool(args) for q, args in conn.commands) == 3
    )
    assert commands[-2:] == [
        f'REVOKE ALL ON TABLE "derived"."{base}" FROM PUBLIC',
        f'GRANT SELECT ON TABLE "derived"."{base}" TO warehouse_ro',
    ]
    if base != stage:
        moves = [q for q in commands if q.startswith("ALTER TABLE")]
        assert moves[0] == f'ALTER TABLE "derived"."{base}" SET SCHEMA "staging_derived"'
        assert (
            " RENAME TO " in moves[1]
            and moves[2] == f'ALTER TABLE "staging_derived"."{stage}" SET SCHEMA "derived"'
        )
    with pytest.raises(ShadowSwapError, match="^COMPENSATION_REQUIRED$"):
        adapter.rollback_swap(receipt.model_copy(update={"retired_table": None}))
    assert tables == {live: 2, receipt.retired_table: 1}
    adapter.rollback_swap(receipt)
    assert tables == {live: 1, staging: 2} and calls[-1].closed
    assert calls[-1].commands[-1][0] == commands[-1]


@pytest.mark.parametrize(
    "issue",
    [
        "missing",
        "readonly",
        "autocommit",
        "database",
        "lock",
        "timeout",
        "driver",
        "long_token",
        "bad_token",
    ],
)
def test_pg_fail_closed_and_disconnect(issue: str) -> None:
    tables = {LIVE: 1}
    if issue != "missing":
        tables[STAGE] = 2
    before = tables.copy()
    errors = {
        "lock": psycopg.errors.LockNotAvailable("private"),
        "timeout": psycopg.errors.QueryCanceled("private"),
        "driver": psycopg.DatabaseError("private"),
    }
    conn = FakeWriter(
        tables,
        user="warehouse_ro" if issue == "readonly" else "writer",
        database="control_plane" if issue == "database" else "warehouse",
        auto=issue == "autocommit",
        failure=errors.get(issue),
    )
    token = {"long_token": "a" * 64, "bad_token": "a.b"}.get(issue, "ab")
    expected = {
        "missing": "STAGING_TABLE_MISSING",
        "timeout": "SWAP_LOCK_TIMEOUT",
        "lock": "SWAP_LOCK_TIMEOUT",
    }.get(issue, "SWAP_EXECUTION_FAILED")
    with pytest.raises(ShadowSwapError, match=f"^{expected}$"):
        PostgresWarehouseShadowSwapper(lambda: conn).atomic_swap(
            staging_table=STAGE, target_derived_table=LIVE, swap_token=token
        )
    assert tables == before
    if issue not in {"long_token", "bad_token"}:
        assert conn.closed
    if issue in errors:
        assert conn.rollbacks == 1
    if issue in {"readonly", "autocommit", "database", "bad_token", "long_token"}:
        assert not any(q.startswith("ALTER") for q, _ in conn.commands)


def test_pg_first_publication_can_be_undone_and_stale_oid_is_rejected() -> None:
    tables = {STAGE: 10}
    adapter = PostgresWarehouseShadowSwapper(lambda: FakeWriter(tables))
    receipt = adapter.atomic_swap(
        staging_table=STAGE, target_derived_table=LIVE, swap_token="first"
    )
    assert receipt.retired_table is None and tables == {LIVE: 10}
    adapter.rollback_swap(receipt)
    assert tables == {STAGE: 10}
    receipt = adapter.atomic_swap(
        staging_table=STAGE, target_derived_table=LIVE, swap_token="second"
    )
    tables[LIVE] = 11
    with pytest.raises(ShadowSwapError, match="^COMPENSATION_REQUIRED$"):
        adapter.rollback_swap(receipt)
    assert tables == {LIVE: 11}


@pytest.mark.parametrize(
    "relpath",
    ["services/data_mcp/tools.py", "services/control_plane/services/shadow_swap_service.py"],
)
def test_writer_imports_are_isolated(tmp_path: Path, relpath: str) -> None:
    path = tmp_path / relpath
    path.parent.mkdir(parents=True)
    path.write_text("from services.warehouse import shadow_swap\n")
    assert any("warehouse writer" in v.message for v in check_repository(tmp_path))


def test_reused_snapshot_restores_previous_generation_and_candidate(h: Harness) -> None:
    h.service.execute_swap(WRITER, request(), TRACE)
    h.w.put_staging_table(
        STAGE, ("v",), [(3,)] * 12, quality_seal=staging_quality_seal(asset(), request())
    )
    with pytest.raises(EntityConflictError):
        h.service.execute_swap(WRITER, request(), "duplicate_quality")
    assert h.epoch() == 2 and h.w.read_live_table(LIVE)[1] == ((2,),) * 12
    # The compensated candidate returned to staging with its original payload.
    assert h.w._tables[STAGE][1][1] == ((3,),) * 12
    h.stage(3)  # the producer seals its corrected quality snapshot
    third = h.service.execute_swap(WRITER, request(3), "corrected_snapshot")
    assert third.entity.new_domain_epoch == 3 and h.w.read_live_table(LIVE)[1] == ((3,),) * 12


def test_post_swap_permissions_are_rechecked(h: Harness) -> None:
    def revoke() -> None:
        with h.uow() as u:
            u.data_assets.upsert(asset(level=ClearanceLevel.RESTRICTED), audit=audit("inflight"))
            u.commit()

    h.w.on_after_swap = revoke
    with pytest.raises(AuthorizationDeniedError):
        h.service.execute_swap(WRITER, request(), TRACE)
    assert h.w.read_live_table(LIVE)[1] == ((1,),)
    assert h.epoch() == 2  # Only the reclassification advanced the epoch.


def test_postgres_read_only_transaction_fails_before_any_lock() -> None:
    conn = FakeWriter({STAGE: 2})
    conn.identity = ("warehouse", "writer", "writer", "on")
    with pytest.raises(ShadowSwapError, match="^SWAP_EXECUTION_FAILED$"):
        PostgresWarehouseShadowSwapper(lambda: conn).atomic_swap(
            staging_table=STAGE, target_derived_table=LIVE, swap_token="abc"
        )
    assert conn.closed and not any("advisory" in q or "ALTER TABLE" in q for q, _ in conn.commands)


def test_waiting_writer_cannot_overtake_compensation(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_published, second_waiting = Event(), Event()
    lock = h.w.serialized

    def watched(
        *, staging_table: str, target_derived_table: str, trace_id: str
    ) -> AbstractContextManager[WarehouseSwapOperations]:
        if trace_id == "trace_second":
            second_waiting.set()
        return lock(
            staging_table=staging_table,
            target_derived_table=target_derived_table,
            trace_id=trace_id,
        )

    monkeypatch.setattr(h.w, "serialized", watched)
    with h.uow() as u:
        u.asset_quality_snapshots.append(request().quality_snapshot)
        u.commit()

    def hold() -> None:
        if h.swaps == 1:
            first_published.set()
            assert second_waiting.wait(5)

    h.w.on_after_swap = hold
    candidate = request(3).model_copy(update={"staging_table": "staging_derived.third"})
    h.w.put_staging_table(
        candidate.staging_table,
        ("v",),
        [(3,)] * 12,
        quality_seal=staging_quality_seal(asset(), candidate),
    )
    with ThreadPoolExecutor(2) as pool:
        failed = pool.submit(h.service.execute_swap, WRITER, request(), "trace_first")
        assert first_published.wait(5)
        winner = pool.submit(h.service.execute_swap, WRITER, candidate, "trace_second")
        with pytest.raises(EntityConflictError):
            failed.result(timeout=5)
        assert winner.result(timeout=5).entity.previous_domain_epoch == 1
    assert h.epoch() == 2 and h.w.read_live_table(LIVE)[1] == ((3,),) * 12


def test_changed_masking_contract_invalidates_inflight_quality_evidence(h: Harness) -> None:
    def change() -> None:
        with h.uow() as u:
            a = u.data_assets.get_by_id("orders")
            col = a.schema_columns[0].model_copy(
                update={"is_sensitive": True, "masking_strategy": MaskingStrategy.HASH_SHA256}
            )
            u.data_assets.upsert(
                a.model_copy(update={"schema_columns": (col,)}), audit=audit("new_mask")
            )
            u.commit()

    h.w.on_after_swap = change
    with pytest.raises(QualityGateFailedError, match="^MASKING_NOT_VERIFIED$"):
        h.service.execute_swap(WRITER, request(), TRACE)
    assert h.w.read_live_table(LIVE)[1] == ((1,),)
    with h.uow() as u:
        assert u.audit_traces.get_by_trace_id(TRACE).status_code == "MASKING_NOT_VERIFIED"


def test_legacy_unmasked_column_gives_audited_denial(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    with h.uow() as u:
        repo_type = type(u.data_assets)
    bad = ColumnMaskingRule(column_name="legacy", data_type="text").model_copy(
        update={"is_sensitive": True}
    )
    monkeypatch.setattr(
        repo_type,
        "get_by_id",
        lambda self, key: asset().model_copy(update={"schema_columns": (bad,)}),
    )
    with pytest.raises(QualityGateFailedError, match="^SENSITIVE_COLUMN_UNMASKED$"):
        h.service.execute_swap(WRITER, request(), TRACE)
    with h.uow() as u:
        assert u.audit_traces.get_by_trace_id(TRACE).status_code == "SENSITIVE_COLUMN_UNMASKED"
    assert h.swaps == 0 and h.epoch() == 1
