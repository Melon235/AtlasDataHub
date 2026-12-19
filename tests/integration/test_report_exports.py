"""An indexed monthly publication, real read-only warehouse, and recoverable CSV export."""

import hashlib
import os
import secrets
import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from functools import partial
from pathlib import Path
from threading import Barrier
from time import perf_counter

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from dagster import materialize
from fastapi.testclient import TestClient
from psycopg import sql
from sqlalchemy.engine import make_url

from benchmarks.business_load import PoolProbe
from services.control_plane.auth.jwt_auth import JwtAuthError
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import ControlPool, control_uow
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import CompiledSqlDecision
from services.control_plane.schemas.exports import Export, ExportPart, Retention
from services.control_plane.schemas.jobs import Effect, Job, Notice
from services.control_plane.services.export_csv import HEADER, render
from services.control_plane.services.export_download import DownloadService
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_retention import purge_expired
from services.control_plane.services.export_work import ExportWorker, _query
from services.control_plane.services.exports import (
    TENANT_FILES,
    ExportCapacityExceeded,
    ExportService,
)
from services.control_plane.services.jobs import JobService, LeaseLost
from services.control_plane.services.shadow_swap_service import ShadowSwapError
from services.data_mcp import executor, policy_compiler
from services.data_mcp.catalog import verify_publications
from services.data_mcp.executor import (
    CancelHandle,
    PostgresWarehouseReadOnlyExecutor,
    WarehouseQueryResult,
)
from services.data_mcp.server import create_data_mcp_app
from services.orchestrator.assets import _domain_assets
from services.orchestrator.catalog import Pipeline, monthly_sales
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.interrupted_export import AFTER_COMMIT, BEFORE_COMMIT
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import ident
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.stage5a.test_dual_repo_real_http_e2e import serve
from tests.stage10.fixtures import scenario, setup_policy, staff
from tests.stage12.support import issue
from tests.stage13.support import FINANCE, REQUEST
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import MINTER

pytestmark = pytest.mark.integration
ROWS = int(os.environ.get("ATLAS_TEST_EXPORT_ROWS", "100003"))


@pytest.fixture
def export_dsn(isolated: tuple[str, str]) -> str:
    # The disposable runner provisions its own login. Existing opt-in installations
    # can use their test-only control DSN if no dedicated test role was supplied.
    base = os.getenv("ATLAS_INTEGRATION_EXPORT_DSN")
    if not base:
        return isolated[0]
    with psycopg.connect(isolated[0]) as owner:
        assert owner.execute("SELECT current_schema()").fetchone() == (isolated[1],)
        owner.execute(sql.SQL(Path("deploy/export-worker-grants.sql").read_text()))
    url = make_url(base).update_query_dict({"options": f"-csearch_path={isolated[1]},public"})
    scoped = url.render_as_string(hide_password=False)
    with psycopg.connect(scoped) as worker:
        check = worker.execute(
            "SELECT current_user, current_schema(), has_database_privilege('warehouse','CONNECT'), "
            "has_table_privilege('account_sessions','SELECT'), has_table_privilege('audit_traces','UPDATE')"
        ).fetchone()
        assert check == ("atlas_export_worker", isolated[1], False, False, False)
    return scoped


class ObservedReads:
    """Record counts and elapsed time only, excluding publication of the monthly snapshot."""

    def __init__(self, driver: PostgresWarehouseReadOnlyExecutor, *, inner_limit: bool) -> None:
        self.driver = driver
        self.inner_limit = inner_limit
        self.page_ms: list[float] = []
        self.counts: list[int] = []

    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        result = await self.driver.execute(
            decision=decision, max_payload_bytes=max_payload_bytes, cancel_handle=cancel_handle
        )
        if result.columns == ("order_id", "amount", "refund_amount"):
            assert decision.enforced_timeout_ms == 5000
            assert decision.compiled_sql
            inner, barrier, outer = decision.compiled_sql.partition("OFFSET 0")
            assert barrier and "OFFSET" not in outer
            assert "ORDER BY" in outer and "LIMIT" in outer
            assert ("ORDER BY" in inner and "LIMIT" in inner) == self.inner_limit
            self.counts.append(result.row_count)
            self.page_ms.append(result.elapsed_ms)
        return result


def _worker_env(dsn: str, key: str, endpoint: str) -> dict[str, str]:
    # The subprocess receives no warehouse DSN or direct source configuration.
    return {
        "CONTROL_PLANE_POSTGRES_DSN": dsn,
        "ATLAS_EXPORT_KEY_HEX": key,
        "ATLAS_JWT_SECRET": AUTH.signing_secret,
        "ATLAS_JWT_ISSUER": AUTH.issuer,
        "DATA_MCP_URL": endpoint + "/mcp",
    }


def _expected_digest(count: int) -> str:
    # Construct the file from the fixture, independently of the production encoder.
    digest = hashlib.sha256(b"order_id,amount_cents,refund_cents,net_cents,reported_cents\r\n")
    for n in range(1, count + 1):
        digest.update(f"{n * 3},1200,200,1000,1200\r\n".encode("ascii"))
    return digest.hexdigest()


def publish_orders(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    count: int,
    *,
    history: int = 0,
    quarter: bool = False,
) -> PostgresWarehouseReadOnlyExecutor:
    p = monthly_sales(pipeline)
    raw = ident(p.raw)
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"]) as connection:
        connection.execute(
            sql.SQL(
                "ALTER TABLE {} ADD COLUMN report_month text DEFAULT '2026-09', ADD COLUMN order_id bigint"
            ).format(raw)
        )
        connection.execute(sql.SQL("UPDATE {} SET region='west',order_id=1").format(raw))
        connection.execute(
            sql.SQL("INSERT INTO {} VALUES ('out-of-period','east',90,1,now(),%s,2)").format(raw),
            ("2026-06" if quarter else "2026-08",),
        )
        connection.execute(
            sql.SQL(
                "INSERT INTO {} SELECT 'private-contact-' || i, 'east', 12, 2, now(), '2026-09', i*3 FROM generate_series(1,%s) i"
            ).format(raw),
            (count,),
        )
        if quarter:
            if not 1 <= count <= 1_000_000 or history:
                raise ValueError("Quarter requires three equal, bounded periods")
            for month in (7, 8):
                connection.execute(
                    sql.SQL(
                        "INSERT INTO {} SELECT 'private-contact-' || (%s+i), 'east', 12, 2, "
                        "now(), %s, (%s+i)*3 FROM generate_series(1,%s) i"
                    ).format(raw),
                    ((9 - month) * count, f"2026-0{month}", (9 - month) * count, count),
                )
        if history:
            if not 1 <= history <= 3000000:
                raise ValueError("Invalid historical order volume")
            connection.execute(
                sql.SQL(
                    "INSERT INTO {} SELECT 'historical-' || i, 'east', 42, 3, now(), "
                    "'2026-0' || (1+mod(i,7))::text, (%s+i)*3 FROM generate_series(1,%s) i"
                ).format(raw),
                (count, history),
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


def test_report_export_concurrent_submission_and_restart(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    export_dsn: str,
) -> None:
    if not 1001 <= ROWS <= 1_000_000:
        raise ValueError("Test volume must be 1001..1000000")
    variant = os.environ.get("ATLAS_TEST_EXPORT_VARIANT", "batch")
    if variant not in ("single", "outer", "batch"):
        raise ValueError("Invalid fetch comparison")
    if variant == "single":
        # Reproduce the single-row driver fallback with the same SQL.
        monkeypatch.setattr(executor, "_EXACT_NUMBERS", frozenset())
    if variant == "outer":
        # Keep numeric prefetch, but use the standard row-policy projection only.
        monkeypatch.setattr(policy_compiler, "_exact_window", lambda _: None)
    pages = (ROWS + 999) // 1000
    driver = ObservedReads(
        publish_orders(resource, pipeline, env, ROWS), inner_limit=variant != "outer"
    )
    db = ControlPool(isolated[0])
    db.open()
    request.addfinalizer(db.close)
    worker_db = ControlPool(export_dsn)
    worker_db.open()
    request.addfinalizer(worker_db.close)
    key = secrets.token_hex(32)
    monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", key)
    cipher = ExportCipher.from_env(AUTH)
    app = create_data_mcp_app(AUTH, uow_factory=db.uow, warehouse_executor=driver)
    with scenario(db.uow, driver) as case:
        report = case.publish()
        token = issue(db.uow, FINANCE)
        services = [ExportService(db.uow, lambda: cipher) for _ in range(2)]
        together = Barrier(32, timeout=20)

        def submit(i: int) -> str:
            together.wait()
            return services[i % 2].request(FINANCE, report, 1, f"request-{i:02}", REQUEST).entity_id

        with ThreadPoolExecutor(max_workers=32) as pool:
            refs = set(pool.map(submit, range(32)))
        (ref,) = refs
        with db.uow() as tx:
            jobs = tx.records.page(Job, {"kind": "REPORT_EXPORT"})
            assert len(jobs) == 1 and jobs[0].state == "PENDING"
        assert JobService(db.uow).tick()
        with serve(app) as endpoint:
            subprocess.run(
                [sys.executable, "-m", "services.control_plane.export_worker", "--once"],
                env=_worker_env(export_dsn, key, endpoint),
                check=True,
                timeout=30,
            )
        first = services[0].get(FINANCE, ref)
        assert first.state == "WRITING" and first.rows_written == 1000
        client = case.service.clients()[0]
        worker = ExportWorker(worker_db.uow, client, cipher)
        start = perf_counter()
        for _ in range(pages + 2):
            if not case.portal.call(worker.tick):
                break
        elapsed = perf_counter() - start
        assert driver.counts == [1000] * (pages - 1) + [ROWS - (pages - 1) * 1000, 0]
        duration = sum(driver.page_ms[1:]) / 1000
        with db.uow() as tx:
            row = tx.records.get(Export, ref)
            job = tx.records.get(Job, row.job_id)
            assert row.state == "READY" and job.state == "SUCCEEDED"
            assert tx.records.get(Effect, row.job_id).fence == job.fence == pages + 1
            assert (
                row.rows_written == ROWS
                and row.gross_cents == 1200 * ROWS
                and row.refund_cents == 200 * ROWS
            )
            assert row.parts == pages
            after = ""
            traces = set()
            largest = 0
            while parts := tx.records.page(ExportPart, {"export_id": ref}, after=after, limit=16):
                for part in parts:
                    assert part.row_count <= 1000
                    traces.add(part.sql_trace)
                    largest = max(largest, part.length)
                after = parts[-1].record_id
            assert len(traces) == pages
        assert _expected_digest(ROWS) == row.sha256
        chunks = hashlib.sha256()
        path = f"/api/v1/exports/{ref}/file"
        at = row.size_bytes // 2
        start = perf_counter()
        with TestClient(
            create_control_plane_app(
                AUTH, db.uow, shared_sessions=True, report_service=case.service
            )
        ) as api:
            for value in (f"bytes=0-{at - 1}", f"bytes={at}-"):
                response = api.get(
                    path,
                    headers={
                        "Authorization": token,
                        "Range": value,
                        "If-Range": '"' + row.sha256 + '"',
                    },
                )
                assert response.status_code == 206 and b"private-contact" not in response.content
                chunks.update(response.content)
            assert chunks.hexdigest() == row.sha256
        download_elapsed = perf_counter() - start
        reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
        if reporter:
            reporter.write_line(
                f"Export rows={row.rows_written} parts={row.parts} bytes={row.size_bytes} max_part={largest} sha256={row.sha256} variant={variant} remaining_worker_seconds={elapsed:.2f} remaining_warehouse_seconds={duration:.2f} download_seconds={download_elapsed:.2f}"
            )
        services[1].cancel(FINANCE, ref, "remove-export")
        rounds = pages // 32 + 1
        assert sum(purge_expired(worker_db.uow) for _ in range(rounds + 1)) == rounds
        with db.uow() as tx:
            assert not tx.records.page(ExportPart, {"export_id": ref})
            assert tx.records.get(Retention, ref).state == "PURGED"
        command.downgrade(Config("alembic.ini"), "20261219_0007")
        command.upgrade(Config("alembic.ini"), "head")
        assert case.service.read(FINANCE, report).amount_cents == 1200 * ROWS


@pytest.mark.parametrize("target", ["WRITING", "READY"])
@pytest.mark.parametrize("moment", ["before", "after"])
def test_export_process_exit_at_commit(
    target: str,
    moment: str,
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
    export_dsn: str,
) -> None:
    driver = ObservedReads(publish_orders(resource, pipeline, env, 1001), inner_limit=True)
    db, recovery = ControlPool(isolated[0]), ControlPool(export_dsn)
    for pool in (db, recovery):
        pool.open()
        request.addfinalizer(pool.close)
    key = secrets.token_bytes(32)
    cipher = ExportCipher(key)
    app = create_data_mcp_app(AUTH, uow_factory=db.uow, warehouse_executor=driver)
    committed = moment == "after"
    publishing = target == "READY"
    with scenario(db.uow, driver) as case:
        report = case.publish()
        issue(db.uow, FINANCE)
        service = ExportService(db.uow, lambda: cipher)
        ref = service.request(FINANCE, report, 1, "exit-at-commit", REQUEST).entity_id
        worker = ExportWorker(recovery.uow, case.service.clients()[0], cipher)
        assert worker.jobs.relay()
        if publishing:
            assert case.portal.call(worker.tick) and case.portal.call(worker.tick)
        prior = service.get(FINANCE, ref)
        assert prior.state == ("VERIFYING" if publishing else "QUEUED")
        with serve(app) as endpoint:
            child = subprocess.run(
                [sys.executable, "-m", "tests.integration.interrupted_export", ref, target, moment],
                env=_worker_env(export_dsn, key.hex(), endpoint),
                timeout=30,
                check=False,
            )
        assert child.returncode == (AFTER_COMMIT if committed else BEFORE_COMMIT)
        with db.uow() as tx:
            row = tx.records.get(Export, ref)
            job = tx.records.get(Job, row.job_id)
            assert row.state == (target if committed else prior.state)
            assert row.parts == len(tx.records.page(ExportPart, {"export_id": ref}))
            assert row.parts == (2 if publishing else int(committed))
            published = publishing and committed
            assert bool(tx.records.find(Effect, job.record_id)) == published
            assert bool(tx.records.find(Notice, job.record_id)) == published
            if committed:
                assert job.state == ("SUCCEEDED" if publishing else "READY")
            else:
                assert job.state == "RUNNING"
                # Advance only the abandoned lease deadline instead of waiting 30 seconds.
                tx.records.save(job.advance(ready_at=tx.records.now() - timedelta(seconds=1)))
                tx.commit()
        for _ in range(4):
            if not case.portal.call(worker.tick):
                break
        assert not case.portal.call(worker.tick)
        expected_reads = [1000, 1, 0]
        if not committed:
            expected_reads = [1000, 1, 0, 0] if publishing else [1000, 1000, 1, 0]
        assert driver.counts == expected_reads
        with db.uow() as tx:
            row = tx.records.get(Export, ref)
            job = tx.records.get(Job, row.job_id)
            (receipt,) = tx.records.page(Effect, {"result_id": ref})
            (notice,) = tx.records.page(Notice, {"subject": ref})
            assert job.state == "SUCCEEDED" and job.fence == receipt.fence == len(expected_reads)
            assert job.record_id == notice.record_id == receipt.record_id
            assert notice.owner == row.owner and notice.kind == "REPORT_EXPORT"
            assert row.state == "READY" and row.sha256 == _expected_digest(1001)
            assert row.rows_written == 1001 and row.gross_cents == 1001 * 1200
            assert row.parts == len(tx.records.page(ExportPart, {"export_id": ref})) == 2
        reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
        if reporter:
            reporter.write_line(
                f"Export exit={moment}-{target} reads={driver.counts} fence={job.fence} "
                f"rows={row.rows_written} parts={row.parts} receipts=1 notices=1 sha256={row.sha256}"
            )


def test_export_slow_readers_release_the_pool_and_stop_after_logout(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
    export_dsn: str,
) -> None:
    driver = publish_orders(resource, pipeline, env, 1001)
    db, auth_db = ControlPool(isolated[0]), ControlPool(isolated[0])
    worker_db = ControlPool(export_dsn)
    for pool in (db, auth_db, worker_db):
        pool.open()
        request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    probe = PoolProbe(db.uow)
    d = DownloadService(probe.uow, lambda: cipher)
    sessions = SharedSessions(auth_db.uow, lambda: MINTER)
    token = issue(auth_db.uow, FINANCE)

    def verify(tx: Tx) -> None:
        sessions.verify_for_dispatch(tx, token, FINANCE)

    with scenario(db.uow, driver) as case:
        report = case.publish()
        service = ExportService(db.uow, lambda: cipher)
        ref = service.request(FINANCE, report, 1, "slow-readers", REQUEST).entity_id
        worker = ExportWorker(worker_db.uow, case.service.clients()[0], cipher)
        for _ in range(3):
            assert case.portal.call(worker.tick)
        assert service.get(FINANCE, ref).state == "READY"
        start = Barrier(12, timeout=15)

        def read_one(_: int) -> Iterator[bytes]:
            start.wait()
            plan = d.prepare(FINANCE, ref, verify)
            reader = d.stream(FINANCE, plan, verify)
            assert next(reader).startswith(HEADER)
            return reader

        with ThreadPoolExecutor(max_workers=12) as pool_threads:
            readers = list(pool_threads.map(read_one, range(12)))
        assert d.capacity.active == 0 and d.capacity.peak <= 4
        # Measure actual borrowed connections separately from application slots.
        assert probe.active == 0 and 1 <= probe.peak <= d.capacity.peak
        at_pause = probe.active
        sessions.logout(token)
        for reader in readers:
            with pytest.raises(JwtAuthError):
                next(reader)
        token = issue(auth_db.uow, FINANCE)
        plan = d.prepare(FINANCE, ref, verify, requested="bytes=-2")
        assert b"".join(d.stream(FINANCE, plan, verify)) == b"\r\n"
        assert probe.active == 0
        reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
        if reporter:
            reporter.write_line(
                f"Export paused_readers={len(readers)} active_at_pause={at_pause} "
                f"peak_handlers={d.capacity.peak} peak_connections={probe.peak} released_after_logout=0"
            )


def test_monthly_order_gate_covers_the_whole_batch_and_enforces_the_cursor(
    resource: WarehouseMaterializerResource, pipeline: Pipeline, env: dict[str, str]
) -> None:
    p = monthly_sales(pipeline)
    raw, stage = ident(p.raw), ident(p.staging)
    m = resource.materializer
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"], autocommit=True) as writer:
        writer.execute(
            sql.SQL(
                "ALTER TABLE {} ADD COLUMN report_month TEXT DEFAULT '2026-09', ADD COLUMN order_id INTEGER"
            ).format(raw)
        )
        # A narrow integer could hold this fixture but cannot cover the cursor contract.
        with pytest.raises(ValueError, match="INVALID_RAW_SOURCE"):
            m.materialize(p)
        writer.execute(sql.SQL("ALTER TABLE {} ALTER COLUMN order_id TYPE BIGINT").format(raw))
        writer.execute(
            sql.SQL("UPDATE {} SET customer_phone_hash='HIDDEN', order_id=1").format(raw)
        )
        writer.execute(
            sql.SQL("INSERT INTO {} VALUES('isolated','west',5,1,now(),'2026-09',99)").format(raw)
        )

        def clean(expected: bool) -> None:
            with m.inspect(p) as gate:
                assert gate.report.masking_verified is expected
                if not expected:
                    with pytest.raises(ValueError):
                        gate.stamp_quality_seal(p.staging, "atlasdh:staged:" + "b" * 64)

        for visible in ("preHIDDEN", "a@b.co", "13900000000", "10000000000000000X"):
            writer.execute(
                sql.SQL("UPDATE {} SET region=%s WHERE order_id=99").format(raw), (visible,)
            )
            m.materialize(p)
            clean(False)
        writer.execute(sql.SQL("UPDATE {} SET region='west' WHERE order_id=99").format(raw))
        m.materialize(p)
        clean(True)
        # Mutating a value or adding a surplus row must independently invalidate equality.
        writer.execute(sql.SQL("UPDATE {} SET amount=9 WHERE order_id=99").format(stage))
        clean(False)
        m.materialize(p)
        writer.execute(
            sql.SQL("INSERT INTO {} VALUES('unmatched','west',8,1,'2026-09',88)").format(stage)
        )
        clean(False)
        m.materialize(p)
        with m.inspect(p) as gate:
            assert gate.report.masking_verified
            writer.execute("SET lock_timeout='150ms'")
            with pytest.raises(psycopg.errors.LockNotAvailable):
                writer.execute(sql.SQL("UPDATE {} SET amount=11 WHERE order_id=99").format(raw))
        writer.execute(
            sql.SQL("UPDATE {} SET region='east',order_id=1 WHERE order_id=99").format(raw)
        )
        with pytest.raises(ShadowSwapError):
            m.materialize(p)
        clean(False)


def test_export_tenant_capacity_and_cancel_racing_two_worker_pools(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    driver = publish_orders(resource, pipeline, env, 1001)
    pools = [ControlPool(isolated[0]) for _ in range(2)]
    for db in pools:
        db.open()
        request.addfinalizer(db.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    services = [ExportService(db.uow, lambda: cipher) for db in pools]
    with scenario(pools[0].uow, driver) as case:
        report = case.publish()
        people = [staff(f"exporter_{i:02}", "report-exporter") for i in range(24)]
        for person in people:
            issue(pools[0].uow, person)
        barrier = Barrier(len(people), timeout=15)

        def compete(i: int) -> str:
            barrier.wait()
            try:
                return (
                    services[i % 2].request(people[i], report, 1, "quota-test", REQUEST).entity_id
                )
            except ExportCapacityExceeded:
                return ""

        with ThreadPoolExecutor(max_workers=len(people)) as threads:
            refs = list(threads.map(compete, range(len(people))))
        assert refs.count("") == len(people) - TENANT_FILES
        winners = [(people[i], ref) for i, ref in enumerate(refs) if ref]
        assert len({ref for _, ref in winners}) == TENANT_FILES
        first, ref = winners[0]
        assert services[1].request(first, report, 1, "other-key", REQUEST).entity_id == ref
        for person, other in winners[1:]:
            services[1].cancel(person, other, "release-file")
        busy = people[refs.index("")]
        with pytest.raises(ExportCapacityExceeded):
            services[0].request(busy, report, 1, "quota-test", REQUEST)
        assert sum(purge_expired(pools[0].uow) for _ in range(TENANT_FILES)) == TENANT_FILES - 1
        workers = [ExportWorker(db.uow, case.service.clients()[0], cipher) for db in pools]
        jobs = workers[0].jobs
        for _ in range(TENANT_FILES):
            assert jobs.relay()
        barrier = Barrier(8, timeout=15)

        def take(i: int) -> Job | None:
            barrier.wait()
            return workers[i % 2].jobs.claim(exports=True)

        with ThreadPoolExecutor(max_workers=8) as threads:
            (old,) = [job for job in threads.map(take, range(8)) if job is not None]
        assert old.subject == ref
        row, scope = workers[0]._prepare(old)
        result, trace = case.portal.call(_query, workers[0].client, scope)
        page = render(row, scope.edition, result)
        with pools[0].uow() as tx:
            tx.records.save(old.advance(ready_at=tx.records.now() - timedelta(seconds=1)))
            tx.commit()
        new = workers[1].jobs.claim(exports=True)
        assert new and new.fence == old.fence + 1
        with pytest.raises(LeaseLost):
            workers[0]._checkpoint(old, row, page, trace)
        barrier = Barrier(2, timeout=15)

        def complete() -> str:
            barrier.wait()
            try:
                return workers[1]._checkpoint(new, row, page, trace).state
            except LeaseLost:
                return "DISCARDED"

        with ThreadPoolExecutor(max_workers=1) as thread:
            future = thread.submit(complete)
            barrier.wait()
            services[0].cancel(first, ref, "cancel-race")
            outcome = future.result(timeout=15)
            assert outcome in ("READY", "DISCARDED")
        assert purge_expired(pools[1].uow)
        with pools[0].uow() as tx:
            assert tx.records.get(Export, ref).state == "CANCELLED"
            assert tx.records.get(Job, old.record_id).state == "CANCELLED"
            assert not tx.records.find(Effect, old.record_id)
            assert not tx.records.page(ExportPart, {"export_id": ref})
            assert not tx.records.page(Retention, {"state": "HELD"})
        assert services[0].request(busy, report, 1, "quota-test", REQUEST).entity_id
        reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
        if reporter:
            reporter.write_line(
                f"Export users={len(people)} accepted={len(winners)} throttled={refs.count('')} competing_workers=8 claims=1 late_writes=0 cancellation={outcome}"
            )
