"""Compete across two independent pools, then recover billed and unbilled operations."""

import multiprocessing
import os
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier

import pytest

from services.control_plane.database import ControlPool, control_uow
from services.control_plane.repositories.errors import EntityConflictError, PersistenceError
from services.control_plane.schemas.quota import ChangeLimits, Charge, Limits, Reconcile
from services.control_plane.services.commands import tenant
from services.control_plane.services.quota import QuotaDenied, QuotaService
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.stage8.test_access import person
from tests.stage11.test_quota import ADMIN
from tests.unit.test_repositories_uow import domain

pytestmark = pytest.mark.integration
_gate: Barrier


def _init(gate: Barrier) -> None:
    global _gate
    _gate = gate


def _spend(offset: int) -> tuple[int, list[tuple[int, str, str]]]:
    pool = ControlPool(os.environ["CONTROL_PLANE_POSTGRES_DSN"])
    pool.open()
    service = QuotaService(pool.uow)

    def one(i: int) -> tuple[int, str, str]:
        who = person("user_" + str(i))
        _gate.wait()
        try:
            charge = service.reserve(who, "same-trace", "PLAN", "local-test", 100)
        except QuotaDenied as exc:
            return i, exc.code, ""
        return i, charge.state, charge.record_id

    try:
        with ThreadPoolExecutor(max_workers=25) as threads:
            return os.getpid(), list(threads.map(one, range(offset, offset + 25)))
    finally:
        pool.close()


def test_quota_atomic_across_replicas(
    isolated: tuple[str, str], pytestconfig: pytest.Config
) -> None:
    with control_uow() as tx:
        tx.domains.create(domain("sales"))
        tx.commit()
    service = QuotaService(control_uow)
    policy = Limits(
        user_tokens=100,
        department_tokens=1000,
        user_slots=1,
        department_slots=3,
        tenant_slots=3,
        queue_seconds=30,
    )
    service.configure(ADMIN, "policy-create", ChangeLimits(expected_version=0, limits=policy))
    ctx = multiprocessing.get_context("spawn")
    gate = ctx.Barrier(50, timeout=35)
    with ProcessPoolExecutor(2, mp_context=ctx, initializer=_init, initargs=(gate,)) as procs:
        results = list(procs.map(_spend, [0, 25]))
    assert len({pid for pid, _ in results}) == 2
    calls = [item for _, batch in results for item in batch]
    counts = Counter(state for _, state, _ in calls)
    assert counts == {"RESERVED": 3, "WAITING": 7, "DEPARTMENT_BUDGET": 40}
    assert service.usage(ADMIN).department_held == 1000
    with control_uow() as tx:
        rows = tx.records.page(Charge, {"tenant": tenant(ADMIN)})
        assert len(rows) == 50 and len({row.owner for row in rows}) == 50
    people = {ref: person("user_" + str(i)) for i, _, ref in calls if ref}
    peak = 0
    for _ in range(10):
        with control_uow() as tx:
            active = tx.records.page(Charge, {"tenant": tenant(ADMIN), "state": "RESERVED"})
        peak = max(peak, len(active))
        ref = active[0].record_id
        assert service.start(people[ref], ref)
        assert service.finish(people[ref], ref, 37).actual == 37
    usage = service.usage(ADMIN)
    assert peak == 3 and usage.department_spent == 370 and usage.department_held == 0
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    if reporter:
        reporter.write_line(
            "AI contention: processes=2 concurrent=50 running=3 waiting=7 budget_denials=40 reserved_tokens=1000 settled_tokens=370 final_held=0"
        )


def test_quota_worker_recovery_and_competing_admins(isolated: tuple[str, str]) -> None:
    with control_uow() as tx:
        tx.domains.create(domain("sales"))
        tx.commit()
    s = QuotaService(control_uow)
    s.configure(
        ADMIN,
        "open-quota",
        ChangeLimits(expected_version=0, limits=Limits(user_tokens=200, department_tokens=400)),
    )
    p = person("user")
    lost = s.reserve(p, "one", "PLAN", "internal", 100)
    assert s.start(p, lost.record_id)
    queued = s.reserve(p, "two", "PLAN", "internal", 100)
    assert queued.state == "WAITING"
    with control_uow() as tx:
        for c in (lost, queued):
            row = tx.records.get(Charge, c.record_id)
            tx.records.save(row.advance(ready_at=tx.records.now() - timedelta(seconds=1)))
        tx.commit()
    with ThreadPoolExecutor(max_workers=4) as workers:
        assert sum(workers.map(lambda _: s.reap_one(), range(4))) == 2
    (bill,) = s.history(ADMIN, unknown=True)
    assert (
        bill.record_id == lost.record_id and s.usage(p).user_held == 100 and not s.usage(p).running
    )
    ready = Barrier(8, timeout=12)

    def correct(i: int) -> int:
        admin = person(f"auditor_{i}", "platform-admin")
        command = Reconcile(
            expected_version=bill.version, actual=10 + i, reference="settlement-receipt"
        )
        ready.wait()
        try:
            s.reconcile(admin, bill.record_id, "recovery-code", command)
        except EntityConflictError:
            return 0
        return command.actual

    with ThreadPoolExecutor(max_workers=8) as workers:
        actual = [n for n in workers.map(correct, range(8)) if n]
    usage = s.usage(p)
    assert actual == [usage.user_spent] == [usage.department_spent] and not usage.user_held
    assert not s.history(ADMIN, unknown=True)
    revised = Limits(user_tokens=250, department_tokens=500)
    s.configure(ADMIN, "raise-quota", ChangeLimits(expected_version=1, limits=revised))
    assert s.revision(ADMIN, 2).limits == revised
    original = s.revision(ADMIN, 1)
    assert original.limits.user_tokens == 200
    with pytest.raises(PersistenceError), control_uow() as tx:
        tx.records.save(original.advance(limits=revised))
    with pytest.raises(PersistenceError), control_uow() as tx:
        settled = tx.records.get(Charge, bill.record_id)
        tx.records.save(settled.advance(actual=1000))
    assert s.revision(ADMIN, 1) == original and s.usage(p).user_spent == actual[0]
