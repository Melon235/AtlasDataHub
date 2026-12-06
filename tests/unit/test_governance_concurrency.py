"""Deterministic contention at the commit boundary, with no external services."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier, Lock

import pytest
from fastapi.testclient import TestClient
from psycopg import errors
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    IdempotencyConflictError,
    MissingDomainEpochError,
)
from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.repositories.postgres import (
    PostgresAuditTraceRepository,
    database_errors,
)
from services.control_plane.schemas.contracts import ClearanceLevel, Principal
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ConcurrencyRetryPolicy,
    ControlPlaneGovernanceService,
    ScopeValidationError,
    compute_request_fingerprint,
)
from tests.unit.test_governance_api import AUTH, BASE, headers
from tests.unit.test_repositories_uow import (
    NOW,
    FakeConnection,
    asset,
    audit,
    domain,
    metric,
    snapshot,
)

OWNER = Principal(
    principal_id="operator",
    subject="op",
    roles=("admin",),
    authorized_domains=("finance", "hr"),
    clearance=ClearanceLevel.RESTRICTED,
)


class CommitWave:
    """Block the first N committing transactions after their snapshots have been taken."""

    def __init__(self, store: InMemoryControlPlaneStore, workers: int) -> None:
        self.barrier = Barrier(workers, timeout=15)
        self.lock = Lock()
        self.store = store
        self.attempts = 0
        self.conflicts = 0

    def factory(self) -> InMemoryControlPlaneUnitOfWork:
        wave = self

        class ContendingUnitOfWork(InMemoryControlPlaneUnitOfWork):
            def commit(self) -> None:
                with wave.lock:
                    wave.attempts += 1
                    first_wave = wave.attempts <= wave.barrier.parties
                if first_wave:
                    wave.barrier.wait()
                try:
                    super().commit()
                except ConcurrentWriteConflictError:
                    with wave.lock:
                        wave.conflicts += 1
                    raise

        return ContendingUnitOfWork(self.store)


def test_ten_http_replays_share_one_commit_and_authorization_is_rechecked() -> None:
    store = InMemoryControlPlaneStore()
    with InMemoryControlPlaneUnitOfWork(store) as setup:
        setup.domains.create(domain("finance"))
        setup.domains.create(domain("hr"))
        setup.commit()
    wave = CommitWave(store, 10)
    with TestClient(create_control_plane_app(AUTH, wave.factory)) as client:
        trace = "concurrent_orders"
        auth = {**headers(client), "X-Trace-Id": trace}
        body = asset(domain_id="finance").model_dump(mode="json")
        path = BASE + "/assets/orders"

        def submit(_: int) -> str:
            response = client.put(path, headers=auth, json=body)
            assert response.status_code == 200 and response.json() == {
                "entity": body,
                "trace_id": trace,
            }
            return response.headers["X-Idempotent-Replay"]

        with ThreadPoolExecutor(max_workers=10) as pool:
            flags = list(pool.map(submit, range(10)))
        assert flags.count("false") == 1 and flags.count("true") == 9
        assert wave.conflicts == 9 and wave.attempts == 10
        assert submit(0) == submit(1) == "true"
        for h, b in (
            (auth, {**body, "description": "changed"}),
            ({**headers(client, owner="somebody_else"), "X-Trace-Id": trace}, body),
        ):
            response = client.put(path, headers=h, json=b)
            assert response.status_code == 409 and response.json() == {
                "reason_code": "IDEMPOTENCY_CONFLICT",
                "status": "DENIED",
            }
        other_action = client.put(
            BASE + "/domains/finance", headers=auth, json=domain("finance").model_dump(mode="json")
        )
        assert other_action.status_code == 409
        revoked = {**headers(client, domains=("hr",)), "X-Trace-Id": trace}
        response = client.put(path, headers=revoked, json=body)
        assert (
            response.status_code == 403 and response.json()["reason_code"] == "AUTHORIZATION_DENIED"
        )
        assert client.get(BASE + "/domains/epochs", headers=auth).json() == {"finance": 2, "hr": 1}
        assert len(client.get(BASE + "/audit", headers=auth).json()) == 1
        # Same trace still returns the original version after a subsequent edit.
        client.put(
            path, headers=headers(client), json={**body, "description": "new version"}
        ).raise_for_status()
        assert submit(0) == "true"
        client.put(
            path, headers=headers(client), json={**body, "domain_id": "hr"}
        ).raise_for_status()
        finance_only = {**headers(client, domains=("finance",)), "X-Trace-Id": trace}
        assert client.put(path, headers=finance_only, json=body).status_code == 403


def test_legacy_traces_timestamps_and_authoritative_domain_response() -> None:
    store = InMemoryControlPlaneStore()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    service = ControlPlaneGovernanceService(factory)
    d = domain("finance")
    with factory() as u:
        u.domains.create(d)
        u.audit_traces.append(audit("legacy"))
        u.commit()
    with pytest.raises(IdempotencyConflictError):
        service.upsert_domain(OWNER, d, "trace_legacy")
    request = d.model_copy(update={"owner": "new owner"})
    written = service.upsert_domain(OWNER, request, "domain_edit")
    assert written.entity.domain_epoch == 2 and not written.idempotent_replay
    service.upsert_domain(OWNER, d, "domain_later")
    replay = service.upsert_domain(OWNER, request, "domain_edit")
    assert replay.entity == written.entity and replay.idempotent_replay
    with pytest.raises(IdempotencyConflictError):
        service.upsert_domain(
            OWNER,
            request.model_copy(update={"updated_at": NOW + timedelta(seconds=1)}),
            "domain_edit",
        )
    assert compute_request_fingerprint(
        "p", "a", "e", '{"one":1,"two":2}'
    ) == compute_request_fingerprint("p", "a", "e", '{"two":2, "one":1}')


@pytest.mark.parametrize("commit_first", [False, True])
def test_retry_opens_fresh_uow_and_converges(commit_first: bool) -> None:
    store = InMemoryControlPlaneStore()
    attempts: list[InMemoryControlPlaneUnitOfWork] = []
    delays: list[float] = []

    class Controlled(InMemoryControlPlaneUnitOfWork):
        def commit(self) -> None:
            if commit_first or len(attempts) == 3:
                super().commit()
            if len(attempts) < 3:
                raise ConcurrentWriteConflictError

    def factory() -> Controlled:
        current = Controlled(store)
        attempts.append(current)
        return current

    service = ControlPlaneGovernanceService(
        factory, sleep_fn=delays.append, jitter_fn=lambda cap: cap
    )
    result = service.upsert_domain(OWNER, domain("finance"), "create_domain")
    assert delays == ([0.005] if commit_first else [0.005, 0.01])
    assert result.idempotent_replay is commit_first and len(attempts) == len(delays) + 1
    with InMemoryControlPlaneUnitOfWork(store) as u:
        assert u.domains.get_domain_epochs(("finance",)) == {"finance": 1}
        assert len(u.audit_traces.list_recent()) == 1


def test_only_concurrent_conflicts_back_off_and_exhaustion_is_409() -> None:
    store = InMemoryControlPlaneStore()
    failure: EntityConflictError = ConcurrentWriteConflictError()
    commits: list[int] = []
    delays: list[float] = []

    class Failing(InMemoryControlPlaneUnitOfWork):
        def commit(self) -> None:
            commits.append(1)
            raise failure

    def factory() -> Failing:
        return Failing(store)

    service = ControlPlaneGovernanceService(
        factory,
        retry_policy=ConcurrencyRetryPolicy(3, 0.01, 0.015),
        sleep_fn=delays.append,
        jitter_fn=lambda cap: cap,
    )
    with pytest.raises(ConcurrentWriteConflictError) as exhausted:
        service.upsert_domain(OWNER, domain("finance"))
    assert exhausted.value is failure and len(commits) == 3 and delays == [0.01, 0.015]
    with TestClient(create_control_plane_app(AUTH, factory)) as client:
        response = client.put(
            BASE + "/domains/finance",
            headers=headers(client),
            json=domain("finance").model_dump(mode="json"),
        )
        assert response.status_code == 409 and response.json()["reason_code"] == "ENTITY_CONFLICT"
    assert len(commits) == 7
    for failure in (EntityConflictError(), IdempotencyConflictError()):
        commits.clear()
        delays.clear()
        with pytest.raises(type(failure)):
            service.upsert_domain(OWNER, domain("finance"))
        assert commits == [1] and delays == []
    with pytest.raises(AuthorizationDeniedError):
        service.upsert_domain(OWNER.model_copy(update={"roles": ()}), domain("finance"))
    with pytest.raises(ScopeValidationError):
        service.upsert_domain(OWNER, domain("finance"), "!")
    with pytest.raises(MissingDomainEpochError):
        service.upsert_asset(OWNER, asset(domain_id="finance"))
    assert commits == [1] and not delays


def test_sixteen_opposing_moves_snapshots_and_metric_updates() -> None:
    store = InMemoryControlPlaneStore()
    domains = ("finance", "hr")
    with InMemoryControlPlaneUnitOfWork(store) as setup:
        for key in domains:
            setup.domains.create(domain(key))
            setup.data_assets.create(asset("stable_" + key, key))
        for i in range(4):
            setup.data_assets.create(asset(f"moving_{i}", domains[i % 2]))
        for i in range(10, 16):
            setup.semantic_metrics.create(
                metric().model_copy(
                    update={
                        "metric_id": f"m{i}",
                        "metric_code": f"c{i}",
                        "domain_id": domains[i % 2],
                    }
                ),
                audit=audit(f"seed_{i}"),
            )
        before = setup.domains.get_domain_epochs(domains)
        setup.commit()
    wave = CommitWave(store, 16)
    service = ControlPlaneGovernanceService(
        wave.factory,
        retry_policy=ConcurrencyRetryPolicy(max_attempts=16),
        jitter_fn=lambda _: 0,
        sleep_fn=lambda _: None,
    )

    def write(i: int) -> str:
        source = domains[i % 2]
        trace = f"mixed_write_{i}"
        if i < 4:
            return service.upsert_asset(
                OWNER, asset(f"moving_{i}", domains[1 - i % 2]), trace
            ).trace_id
        if i < 10:
            snap = snapshot(f"s{i}").model_copy(
                update={"asset_id": "stable_" + source, "domain_id": source}
            )
            return service.append_quality_snapshot(OWNER, snap, trace).trace_id
        changed = metric().model_copy(
            update={
                "metric_id": f"m{i}",
                "metric_code": f"c{i}",
                "domain_id": source,
                "display_name": f"changed_{i}",
            }
        )
        return service.upsert_metric(OWNER, changed, trace).trace_id

    with ThreadPoolExecutor(max_workers=16) as pool:
        completed = [f.result(timeout=25) for f in [pool.submit(write, i) for i in range(16)]]
    with InMemoryControlPlaneUnitOfWork(store) as u:
        after = u.domains.get_domain_epochs(domains)
        assert after == {key: before[key] + 10 for key in domains}
        for i in range(4):
            assert u.data_assets.get_by_id(f"moving_{i}").domain_id == domains[1 - i % 2]
        for key in domains:
            assert {
                s.snapshot_id for s in u.asset_quality_snapshots.list_for_asset("stable_" + key)
            } == {f"s{i}" for i in range(4, 10) if domains[i % 2] == key}
        for i in range(10, 16):
            assert u.semantic_metrics.get_by_id(f"m{i}").display_name == f"changed_{i}"
        assert len(completed) == len(set(completed)) == 16
        assert len(u.audit_traces.list_recent()) == 22
        assert all(u.audit_traces.get_idempotency_record(key) is not None for key in completed)
        assert wave.attempts == 16 + wave.conflicts and wave.conflicts >= 15
        print(
            f"mixed workers=16 attempts={wave.attempts} retries={wave.conflicts} commits=16 epochs={before}->{after}"
        )


@pytest.mark.parametrize(
    ("driver", "expected"),
    [
        (errors.SerializationFailure, ConcurrentWriteConflictError),
        (errors.DeadlockDetected, ConcurrentWriteConflictError),
        (errors.UniqueViolation, EntityConflictError),
    ],
)
def test_exact_driver_classification(
    driver: type[Exception], expected: type[EntityConflictError]
) -> None:
    with pytest.raises(expected) as caught, database_errors():
        raise driver()
    assert type(caught.value) is expected


def test_postgres_idempotency_payload_is_bound_and_validated() -> None:
    conn = FakeConnection()
    conn.transaction_status = TransactionStatus.INTRANS
    repo = PostgresAuditTraceRepository(conn)
    row = audit("postgres")
    entry = IdempotencyRecord(
        trace_id=row.trace_id,
        principal_id=row.principal_id,
        action=row.action,
        request_fingerprint="a" * 64,
        response_entity={"owner": "private owner"},
    )
    conn.results.append([{"written": 1}])
    repo.append(row, idempotency=entry)
    query, params = conn.calls[-1]
    payload = params[-1]
    assert isinstance(payload, Jsonb) and payload.obj == {
        "idempotency": entry.model_dump(mode="json")
    }
    assert '"audit_payload"' in query and "private owner" not in query
    conn.results.append(
        [
            {
                "principal_id": row.principal_id,
                "action": row.action,
                "idempotency": payload.obj["idempotency"],
            }
        ]
    )
    assert repo.get_idempotency_record(row.trace_id) == entry
    assert "audit_payload -> 'idempotency'" in conn.calls[-1][0]
    assert conn.calls[-1][1] == (row.trace_id,)
    conn.results.append([])
    assert repo.get_idempotency_record("missing_trace") is None
    malformed_payloads: list[dict[str, object]] = [
        {},
        {"idempotency": {}},
        {"idempotency": {**entry.model_dump(), "trace_id": "other_trace"}},
    ]
    for malformed in malformed_payloads:
        conn.results.append(
            [
                {
                    "principal_id": row.principal_id,
                    "action": row.action,
                    "idempotency": malformed.get("idempotency"),
                }
            ]
        )
        with pytest.raises(IdempotencyConflictError):
            repo.get_idempotency_record(row.trace_id)
    assert conn.commits == conn.rollbacks == 0


def test_snapshot_replay_and_rollback_share_the_audit_transaction() -> None:
    store = InMemoryControlPlaneStore()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    with factory() as uow:
        uow.domains.create(domain("finance"))
        uow.data_assets.create(asset(domain_id="finance"))
        uow.commit()
    request = snapshot().model_copy(update={"domain_id": "finance"})
    trace = "quality_replay"

    class Interrupted(InMemoryControlPlaneUnitOfWork):
        def commit(self) -> None:
            raise EntityConflictError

    with pytest.raises(EntityConflictError):
        ControlPlaneGovernanceService(lambda: Interrupted(store)).append_quality_snapshot(
            OWNER, request, trace
        )
    with factory() as uow:
        assert uow.audit_traces.get_idempotency_record(trace) is None
        assert uow.audit_traces.list_recent() == []
        assert uow.asset_quality_snapshots.list_for_asset("orders") == []
        assert uow.domains.get_by_id("finance").domain_epoch == 1
    service = ControlPlaneGovernanceService(factory)
    first = service.append_quality_snapshot(OWNER, request, trace)
    second = service.append_quality_snapshot(OWNER, request, trace)
    assert first.entity == second.entity == request
    assert not first.idempotent_replay and second.idempotent_replay
    with factory() as uow:
        assert uow.domains.get_by_id("finance").domain_epoch == 2
        assert uow.asset_quality_snapshots.list_for_asset("orders") == [request]
        assert len(uow.audit_traces.list_recent()) == 1
