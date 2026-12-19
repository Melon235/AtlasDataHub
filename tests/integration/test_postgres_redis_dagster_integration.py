"""Native infrastructure checks. Objects belong to a unique, disposable test namespace."""

import os
import secrets
import socket
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from io import BufferedIOBase
from pathlib import Path
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from dagster import materialize
from psycopg import sql
from sqlalchemy.engine import make_url

from services.control_plane.repositories.errors import ConcurrentWriteConflictError
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import DomainSpec
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
    ShadowSwapRequest,
    staging_quality_seal,
)
from services.orchestrator.assets import _domain_assets
from services.orchestrator.catalog import PIPELINES, Pipeline, monthly_sales
from services.orchestrator.resources import WarehouseMaterializerResource, create_runtime
from services.warehouse.shadow_swap import PostgresWarehouseShadowSwapper

pytestmark = pytest.mark.integration
REQUIRED = (
    "CONTROL_PLANE_DSN",
    "WAREHOUSE_WRITER_DSN",
    "WAREHOUSE_RO_DSN",
    "REDIS_HOST",
    "REDIS_PORT",
)
TABLES = {
    "ai_quota_policies",
    "ai_dispatch_queues",
    "ai_quota_revisions",
    "ai_usage_accounts",
    "ai_charges",
    "account_sessions",
    "account_authorities",
    "report_series",
    "report_subscriptions",
    "subscription_alarms",
    "report_fanouts",
    "dispute_fanouts",
    "report_rule_slots",
    "report_rule_windows",
    "finance_books",
    "finance_deliveries",
    "finance_delivery_parts",
    "finance_posted_parts",
    "finance_operators",
    "finance_positions",
    "finance_adjustments",
    "finance_postings",
    "finance_carry",
    "finance_reopenings",
    "finance_closings",
    "report_deliveries",
    "report_exports",
    "export_parts",
    "export_retention",
    "command_receipts",
    "command_attempts",
    "access_cases",
    "outbox_events",
    "async_jobs",
    "quality_reviews",
    "monthly_reports",
    "report_editions",
    "dispute_tickets",
    "dispute_submissions",
    "report_candidates",
    "job_effects",
    "inbox_notices",
    "domains",
    "data_assets",
    "asset_bindings",
    "semantic_metrics",
    "rbac_policies",
    "asset_quality_snapshots",
    "audit_traces",
}


@pytest.fixture
def env() -> dict[str, str]:
    config = {key: os.environ.get("ATLAS_INTEGRATION_" + key, "") for key in REQUIRED}
    if not all(config.values()):
        pytest.skip("显式集成连接配置不完整")
    return config


@pytest.fixture
def isolated(env: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[str, str]]:
    dsn = env["CONTROL_PLANE_DSN"]
    schema = "verify_" + uuid4().hex
    name = sql.Identifier(schema)
    with psycopg.connect(dsn, autocommit=True) as c:
        assert c.info.dbname == "control_plane" and c.info.server_version == 170008
        assert c.execute(
            "SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname='pg_trgm'"
        ).fetchone() == ("public",)
        c.execute(sql.SQL("CREATE SCHEMA {}").format(name))
        try:
            # An explicit local version table also shadows an already migrated public database.
            c.execute(
                sql.SQL(
                    "CREATE TABLE {}.alembic_version(version_num varchar(32) PRIMARY KEY)"
                ).format(name)
            )
            url = make_url(dsn).update_query_dict({"options": f"-csearch_path={schema},public"})
            scoped = url.render_as_string(hide_password=False)
            monkeypatch.setenv("CONTROL_PLANE_POSTGRES_DSN", scoped)
            command.upgrade(Config("alembic.ini"), "head")
            yield scoped, schema
        finally:
            # An opt-in restart can invalidate the original setup connection.
            with psycopg.connect(dsn, autocommit=True) as cleanup:
                cleanup.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(name))


@pytest.mark.integration
def test_migration_cycle(isolated: tuple[str, str]) -> None:
    dsn, schema = isolated

    def inspect() -> set[str]:
        with psycopg.connect(dsn) as c:
            return {
                r[0]
                for r in c.execute("SELECT tablename FROM pg_tables WHERE schemaname=%s", (schema,))
            } - {"alembic_version"}

    assert inspect() == TABLES
    with psycopg.connect(dsn) as c:
        assert c.execute("SELECT current_schema()").fetchone() == (schema,)
        assert c.execute(
            "SELECT EXISTS(SELECT FROM pg_constraint WHERE connamespace=%s::regnamespace AND conname='ck_domains_epoch_positive' AND convalidated)",
            (schema,),
        ).fetchone() == (True,)
        triggers = c.execute(
            "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid WHERE c.relnamespace=%s::regnamespace AND t.tgisinternal AND t.tgenabled='O'",
            (schema,),
        ).fetchone()
        assert triggers and triggers[0] > 0
    command.downgrade(Config("alembic.ini"), "base")
    assert inspect() == set()
    command.upgrade(Config("alembic.ini"), "head")
    assert inspect() == TABLES


@pytest.fixture
def resource(
    isolated: tuple[str, str], env: dict[str, str], tmp_path: Path
) -> WarehouseMaterializerResource:
    root = tmp_path / "knowledge"
    root.mkdir()
    r = create_runtime(
        root,
        control_dsn=isolated[0],
        warehouse_dsn=env["WAREHOUSE_WRITER_DSN"],
        hash_salt=secrets.token_hex(32),
    )
    now = datetime.now(UTC)
    with r.control.uow() as tx:
        tx.domains.create(
            DomainSpec(
                domain_id="sales",
                display_name="Sales",
                owner="verification",
                knowledge_dir_relpath="sales",
                created_at=now,
                updated_at=now,
            )
        )
        tx.commit()
    return r


@pytest.mark.integration
def test_serializable_retry(resource: WarehouseMaterializerResource) -> None:
    meet = Barrier(2, timeout=10)

    def increment() -> list[str | None]:
        states: list[str | None] = []

        def write() -> None:
            with resource.control.uow() as tx:
                tx.domains.get_domain_epochs(["sales"])
                if not states:
                    meet.wait()
                try:
                    tx.domains.bump_domain_epoch("sales")
                    tx.commit()
                except ConcurrentWriteConflictError as exc:
                    assert isinstance(exc.__cause__, psycopg.Error)
                    states.append(exc.__cause__.sqlstate)
                    raise

        resource.control.swap._retry(write)
        return states

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = [workers.submit(increment) for _ in range(2)]
        assert [s for f in results for s in f.result(timeout=20)] == ["40001"]
    with resource.control.uow() as tx:
        assert tx.domains.get_domain_epochs(["sales"]) == {"sales": 3}


def ident(name: str) -> sql.Identifier:
    return sql.Identifier(*name.split("."))


@pytest.fixture
def pipeline(env: dict[str, str]) -> Iterator[Pipeline]:
    stem = "probe_" + uuid4().hex[:16]
    p = replace(
        PIPELINES[0],
        raw="raw_restricted." + stem,
        staging="staging_derived." + stem + "_stg",
        live="derived." + stem,
        asset=PIPELINES[0].asset.model_copy(update={"asset_id": stem, "asset_name": stem}),
    )
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"], autocommit=True) as c:
        assert c.info.dbname == "warehouse" and c.info.server_version == 170008
        c.execute(
            sql.SQL(
                "CREATE TABLE {}(customer_phone_hash text, region text, amount numeric, refund_amount numeric,source_updated_at timestamptz)"
            ).format(ident(p.raw))
        )
        try:
            c.execute(
                sql.SQL("INSERT INTO {} VALUES(%s,'east',42,2,now())").format(ident(p.raw)),
                ("governed-fixture",),
            )
            yield p
        finally:
            # The existing live generation, when retired, has this unique test-only prefix.
            with psycopg.connect(env["WAREHOUSE_WRITER_DSN"], autocommit=True) as cleanup:
                for schema, table in cleanup.execute(
                    "SELECT schemaname,tablename FROM pg_tables WHERE schemaname IN ('raw_restricted','derived','staging_derived') AND (tablename=ANY(%s) OR starts_with(tablename,%s))",
                    ([stem, stem + "_stg"], stem + "__prev_"),
                ).fetchall():
                    cleanup.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(schema, table)))


@pytest.mark.integration
def test_monthly_materialization_is_atomic_across_masking_batches(
    resource: WarehouseMaterializerResource, pipeline: Pipeline, env: dict[str, str]
) -> None:
    sales = monthly_sales(pipeline)
    raw = ident(sales.raw)
    adapter = resource.materializer
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"], autocommit=True) as w:
        w.execute(
            sql.SQL(
                "ALTER TABLE {} ADD COLUMN report_month text DEFAULT '2026-09', ADD COLUMN order_id bigint"
            ).format(raw)
        )
        w.execute(sql.SQL("UPDATE {} SET order_id=1").format(raw))
        w.execute(
            sql.SQL(
                "INSERT INTO {} SELECT 'fixture-batch-' || i, 'east', 42, 2, now(), '2026-09', i FROM generate_series(2,1005) i"
            ).format(raw)
        )
        adapter.materialize(sales)
        with adapter.inspect(sales) as original:
            assert original.report.row_count == 1005 and original.report.masking_verified
        for duplicate_or_missing in (1005, None):
            w.execute(
                sql.SQL(
                    "INSERT INTO {} VALUES ('fixture-invalid-order','east',42,2,now(),'2026-09',%s)"
                ).format(raw),
                (duplicate_or_missing,),
            )
            with pytest.raises(ShadowSwapError, match="SWAP_EXECUTION_FAILED"):
                adapter.materialize(sales)
            w.execute(
                sql.SQL(
                    "DELETE FROM {} WHERE customer_phone_hash = 'fixture-invalid-order'"
                ).format(raw)
            )
            # The previous private generation must still match its stored OID and source.
            with adapter.inspect(sales) as restored:
                assert restored.report.row_count == 1005 and restored.report.masking_verified
        # A short secret on one row is embedded in another row's public scalar.
        # Per-bucket comparison of both sides would miss this copy.
        w.execute(
            sql.SQL("UPDATE {} SET customer_phone_hash='scope-secret' WHERE order_id=2").format(raw)
        )
        w.execute(
            sql.SQL(
                "UPDATE {} SET region='prefix-scope-secret-suffix' WHERE order_id=("
                "SELECT min(order_id) FROM {} WHERE (hashint8(order_id)&7)<>(hashint8(2)&7))"
            ).format(raw, raw)
        )
        adapter.materialize(sales)
        with adapter.inspect(sales) as leak:
            assert not leak.report.masking_verified


@pytest.mark.integration
def test_masking_acl_timeout(
    resource: WarehouseMaterializerResource, pipeline: Pipeline, env: dict[str, str]
) -> None:
    p = pipeline
    m = resource.materializer
    m.materialize(p)
    with m.inspect(p) as gate:
        assert gate.report.masking_verified and gate.report.row_count == 1
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"], autocommit=True) as w:
        w.execute(sql.SQL("UPDATE {} SET amount=amount+1").format(ident(p.staging)))
        with m.inspect(p) as gate:
            assert not gate.report.masking_verified
        w.execute(sql.SQL("CREATE TABLE {}(n int)").format(ident(p.live)))
        w.execute(sql.SQL("GRANT SELECT ON {} TO warehouse_ro").format(ident(p.live)))
        with psycopg.connect(env["WAREHOUSE_RO_DSN"], autocommit=True) as ro:
            assert ro.info.user == "warehouse_ro" and ro.info.dbname == "warehouse"
            assert ro.execute("SHOW default_transaction_read_only").fetchone() == ("on",)
            assert ro.execute(
                "SELECT setting::int FROM pg_settings WHERE name='statement_timeout'"
            ).fetchone() == (5000,)
            assert ro.execute(
                "SELECT bool_or(has_database_privilege(current_user, datname,'CONNECT')) FROM pg_database WHERE datname IN ('control_plane','atlasrag','dagster')"
            ).fetchone() == (False,)
            assert ro.execute(sql.SQL("TABLE {}").format(ident(p.live))).fetchall() == []
            for private in (p.raw, p.staging):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    ro.execute(sql.SQL("TABLE {}").format(ident(private)))
            with w.transaction():
                w.execute(sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(ident(p.live)))
                with ro.transaction():
                    # Isolate the 5 s statement deadline from the shorter 2 s lock timer.
                    ro.execute("SET LOCAL lock_timeout='0'")
                    with pytest.raises(psycopg.errors.QueryCanceled):
                        ro.execute(sql.SQL("TABLE {}").format(ident(p.live)))


@pytest.mark.integration
def test_native_swap_and_recovery(
    resource: WarehouseMaterializerResource, pipeline: Pipeline, env: dict[str, str]
) -> None:
    p = pipeline
    with resource.control.uow() as tx:
        tx.data_assets.create(p.asset)
        tx.commit()
    resource.materializer.materialize(p)
    with resource.materializer.inspect(p) as gate:
        assert gate.report.masking_verified
        snap = gate.report.to_snapshot(
            asset_id=p.asset.asset_id,
            domain_id=p.domain,
            snapshot_id=uuid4().hex,
            checked_at=datetime.now(UTC),
        )
        request = ShadowSwapRequest(
            domain_id=p.domain,
            asset_id=p.asset.asset_id,
            binding_id=p.asset.asset_id + "_binding",
            staging_table=p.staging,
            target_derived_table=p.live,
            raw_source_ref=p.raw,
            quality_snapshot=snap,
        )
        seal = staging_quality_seal(p.asset, request)
        gate.stamp_quality_seal(p.staging, seal)
    swapper = PostgresWarehouseShadowSwapper(lambda: psycopg.connect(env["WAREHOUSE_WRITER_DSN"]))
    with psycopg.connect(env["WAREHOUSE_WRITER_DSN"], autocommit=True) as c:
        c.execute(sql.SQL("CREATE TABLE {}(amount int)").format(ident(p.live)))
        c.execute(sql.SQL("INSERT INTO {} VALUES(7)").format(ident(p.live)))
    with swapper.serialized(
        staging_table=p.staging, target_derived_table=p.live, trace_id=uuid4().hex
    ) as op:
        args = dict(staging_table=p.staging, target_derived_table=p.live, swap_token=uuid4().hex)
        with pytest.raises(QualityGateFailedError):
            op.atomic_swap(**args, quality_seal="unsealed")
        with ThreadPoolExecutor(max_workers=1) as workers:
            with psycopg.connect(env["WAREHOUSE_WRITER_DSN"]) as reader:
                reader.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(ident(p.live)))
                future = workers.submit(op.atomic_swap, **args, quality_seal=seal)
                until = time.monotonic() + 1.5
                while reader.execute(
                    "SELECT EXISTS(SELECT FROM pg_locks WHERE relation=%s::regclass AND mode='AccessExclusiveLock' AND NOT granted)",
                    (p.live,),
                ).fetchone() != (True,):
                    assert time.monotonic() < until, "Did not observe the publication lock"
                    time.sleep(0.01)
            receipt = future.result(timeout=5)
        with psycopg.connect(env["WAREHOUSE_RO_DSN"]) as ro:
            assert ro.execute(
                sql.SQL("SELECT amount FROM {}").format(ident(p.live))
            ).fetchone() == (42,)
        # Exercise the same compensation operation as a failed control-plane commit.
        op.rollback_swap(receipt)
        with psycopg.connect(env["WAREHOUSE_RO_DSN"]) as ro:
            assert ro.execute(
                sql.SQL("SELECT amount FROM {}").format(ident(p.live))
            ).fetchone() == (7,)

    def fail_commit(tx: PostgresControlPlaneUnitOfWork) -> None:
        # The DDL transaction has committed while the control-plane transaction is pending.
        with psycopg.connect(env["WAREHOUSE_RO_DSN"]) as ro:
            assert ro.execute(
                sql.SQL("SELECT amount FROM {}").format(ident(p.live))
            ).fetchone() == (42,)
        raise ConnectionError("INJECTED_COMMIT_FAILURE")

    with (
        patch.object(PostgresControlPlaneUnitOfWork, "commit", fail_commit),
        pytest.raises(ConnectionError, match="INJECTED_COMMIT_FAILURE"),
    ):
        resource.control.swap.execute_swap(resource.control.principal, request, uuid4().hex)
    with psycopg.connect(env["WAREHOUSE_RO_DSN"]) as ro:
        assert ro.execute(sql.SQL("SELECT amount FROM {}").format(ident(p.live))).fetchone() == (7,)
    with resource.control.uow() as tx:
        assert tx.domains.get_domain_epochs(["sales"]) == {"sales": 1}


@pytest.mark.integration
def test_dagster_native_publish(
    resource: WarehouseMaterializerResource, pipeline: Pipeline, env: dict[str, str]
) -> None:
    with resource.control.uow() as tx:
        tx.data_assets.create(pipeline.asset)
        tx.commit()
    assets, gate = _domain_assets(pipeline)
    run = materialize([*assets, gate], resources={"governance": resource})
    assert run.success and len(run.get_asset_check_evaluations()) == 1
    with resource.control.uow() as tx:
        assert tx.domains.get_domain_epochs(["sales"]) == {"sales": 2}
        assert tx.asset_bindings.get_by_id(pipeline.asset.asset_id + "_binding").masking_pushed_down
    with psycopg.connect(env["WAREHOUSE_RO_DSN"]) as ro:
        assert ro.execute(
            sql.SQL("SELECT amount,length(customer_phone_hash) FROM {}").format(
                ident(pipeline.live)
            )
        ).fetchone() == (42, 64)


def resp(stream: BufferedIOBase, *args: bytes) -> bytes | None:
    stream.write(b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n" % len(a) + a + b"\r\n" for a in args))
    stream.flush()
    line = stream.readline(4096)
    assert line.endswith(b"\r\n")
    if line[:1] == b"+":
        return line[1:-2]
    assert line[:1] == b"$"
    n = int(line[1:-2])
    if n == -1:
        return None
    assert 0 <= n <= 65536
    data = stream.read(n)
    assert len(data) == n and stream.read(2) == b"\r\n"
    return data


@pytest.mark.integration
def test_redis_ttl_scope(env: dict[str, str]) -> None:
    with (
        socket.create_connection((env["REDIS_HOST"], int(env["REDIS_PORT"])), timeout=4) as sock,
        sock.makefile("rwb") as f,
    ):
        assert resp(f, b"PING") == b"PONG"
        info = resp(f, b"INFO", b"server")
        assert info and b"redis_version:8.2.10" in info.split(b"\r\n")
        prefix = b"atlasdh:sql:verification:" + uuid4().hex.encode()
        assert resp(f, b"SET", prefix + b":east", b"east", b"PX", b"450", b"NX") == b"OK"
        assert resp(f, b"GET", prefix + b":west") is None
        assert resp(f, b"GET", prefix + b":east") == b"east"
        start = time.monotonic()
        while resp(f, b"GET", prefix + b":east") is not None:
            assert time.monotonic() - start < 3
            time.sleep(0.04)
