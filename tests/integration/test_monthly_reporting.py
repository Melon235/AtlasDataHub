"""End-to-end report contention with two real databases and a controlled knowledge response."""

from concurrent.futures import ThreadPoolExecutor
from functools import partial
from threading import Barrier
from time import perf_counter
from uuid import uuid4

import psycopg
import pytest
from dagster import materialize
from psycopg import sql

from services.control_plane.database import ControlPool, control_uow
from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.schemas.reports import Submission, Ticket
from services.control_plane.services.jobs import JobService
from services.control_plane.services.transactions import account_key
from services.data_mcp.catalog import verify_publications
from services.data_mcp.executor import PostgresWarehouseReadOnlyExecutor
from services.orchestrator.assets import _domain_assets
from services.orchestrator.catalog import Pipeline, monthly_sales
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import ident
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.stage10.fixtures import CLAIM, INPUT, PROPOSE, REVIEWER, scenario, setup_policy, staff
from tests.stage10.replicas import check_readers

pytestmark = pytest.mark.integration


def publish_data(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    *,
    orders: int = 2,
) -> PostgresWarehouseReadOnlyExecutor:
    if not 2 <= orders <= 100003:
        raise ValueError("Invalid finance journey order count")
    p = monthly_sales(pipeline)
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"]) as cursor:
        cursor.execute(
            sql.SQL(
                "ALTER TABLE {} ADD COLUMN report_month TEXT DEFAULT '2026-09', ADD COLUMN order_id BIGINT"
            ).format(ident(p.raw))
        )
        cursor.execute(
            sql.SQL("UPDATE {} SET amount=120, refund_amount=12,order_id=1").format(ident(p.raw))
        )
        cursor.execute(
            sql.SQL(
                "INSERT INTO {} VALUES ('person-2','east',80,8,now(),'2026-09',2),('person-3','east',150,20,now(),'2026-08',3),('person-4','west',300,40,now(),'2026-09',4)"
            ).format(ident(p.raw))
        )
        if orders > 2:
            cursor.execute(
                sql.SQL(
                    "INSERT INTO {} SELECT 'private-journey-' || i, 'east',12,2,now(),'2026-09',i FROM generate_series(5,%s) AS i"
                ).format(ident(p.raw)),
                (orders + 2,),
            )
    with control_uow() as tx:
        tx.data_assets.create(p.asset)
        tx.commit()
    assets, gate = _domain_assets(p)
    assert materialize([*assets, gate], resources={"governance": resource}).success
    setup_policy(control_uow, table=p.live, local=False)
    return PostgresWarehouseReadOnlyExecutor(
        lambda: psycopg.connect(env["WAREHOUSE_RO_DSN"]),
        verify_publications=partial(verify_publications, control_uow),
    )


def test_one_ticket_one_claim_one_publication(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    pytestconfig: pytest.Config,
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
) -> None:
    driver = publish_data(resource, pipeline, env)
    database = ControlPool(isolated[0])
    database.open()
    request.addfinalizer(database.close)
    with scenario(database.uow, driver) as case:
        report = case.publish()
        s = case.service
        employees = [staff(f"employee_{i:03}") for i in range(100)]
        submit = Barrier(100, timeout=20)

        def once(i: int) -> tuple[str, int]:
            submit.wait()
            start = perf_counter()
            body = INPUT.model_copy(
                update={"detail": f"private_{i}", "evidence_ref": f"private_ref_{i}"}
            )
            result = s.dispute(employees[i], report, 1, "same-key-actors", body)
            return result.entity_id, round(1000 * (perf_counter() - start))

        with ThreadPoolExecutor(max_workers=100) as pool:
            results = list(pool.map(once, range(100)))
        assert len({row[0] for row in results}) == 1
        ref = results[0][0]
        with control_uow() as tx:
            users = tx.records.page(Submission, {"ticket_id": ref}, limit=101)
            assert len(users) == 100 and len({item.owner for item in users}) == 100
            assert {item.owner for item in users} == {account_key(p) for p in employees}
            assert len(tx.records.page(Ticket, {"report_id": report})) == 1
        assert s.mine(employees[20], ref).detail == "private_20"
        assert "private_" not in s.ticket(employees[50], ref).model_dump_json()
        claim = Barrier(50, timeout=20)

        def worker(i: int) -> int | None:
            actor = staff(f"handler_{i}", "report-handler")
            claim.wait()
            try:
                s.handle(actor, ref, uuid4().hex, CLAIM)
                return i
            except EntityConflictError:
                return None

        with ThreadPoolExecutor(max_workers=50) as pool:
            winners = [x for x in pool.map(worker, range(50)) if x is not None]
        assert len(winners) == 1
        s.handle(staff(f"handler_{winners[0]}", "report-handler"), ref, "propose-sale", PROPOSE)
        case.accept(ref)
        jobs = JobService(control_uow)
        assert jobs.tick()
        assert s.ticket(REVIEWER, ref).state == "READY"
        assert s.read(employees[0], report).amount_cents == 20000
        check_readers(report, lambda: case.release(ref))
        for _ in range(100):
            assert jobs.tick()
        assert not jobs.tick()
        assert sum(len(jobs.inbox(user, "sales")) for user in employees) == 100
        assert s.read(employees[1], report, 1).amount_cents == 20000
        assert s.read(employees[1], report).amount_cents == 18000
        assert s.ticket(employees[0], ref).state == "RESOLVED"
        times = sorted(row[1] for row in results)
        reporter = pytestconfig.pluginmanager.getplugin("terminalreporter")
        if reporter:
            reporter.write_line(
                f"monthly report submissions=100 tickets=1 handlers=1/50 notices=100 read_processes=2 after_revoke=401,200 peak_write_slots={s.writers.peak} rejections={s.writers.rejected} amount_cents=20000->18000 p95_ms={times[94]} p99_ms={times[98]}"
            )
