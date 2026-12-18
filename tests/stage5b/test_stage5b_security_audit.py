from collections.abc import Sequence
from pathlib import Path

import psycopg
import pytest
from dagster import DagsterInstance, build_init_resource_context
from psycopg import sql

from services.control_plane.schemas.contracts import MaskingStrategy
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
)
from services.orchestrator.masking import (
    apply_masking_rules,
    build_pgcrypto_select_expressions,
    evaluate_staging_batch,
)
from services.orchestrator.resources import governed_runtime
from services.orchestrator.warehouse_materializer import PostgresPgcryptoStagingMaterializer
from services.warehouse.shadow_swap import PostgresWarehouseShadowSwapper
from tests.stage5b.test_masking_and_quality import rule
from tests.stage5b.test_pg_staging_materializer import Connection, P

DEPLOY = Path(__file__).resolve().parents[2] / "deploy"


@pytest.mark.parametrize("public", ["预算组王林", 15500000001])
def test_no_plaintext_in_any_public_cell(public: object) -> None:
    rules = (rule("owner", MaskingStrategy.PARTIAL_MASK), rule("label", MaskingStrategy.NONE))
    raw: list[dict[str, object]] = [
        {"owner": "王林", "label": "运营"},
        {"owner": "其他", "label": public},
    ]
    masked = apply_masking_rules(raw, rules, hash_salt="local")
    report = evaluate_staging_batch(
        masked, rules, raw_rows=raw, hash_salt="local", freshness_lag_seconds=0
    )
    assert not report.masking_verified and report.quality_status == "FAIL"
    assert report.findings[0].column_name == "label"
    assert str(public) not in report.model_dump_json()


def test_invalid_sensitive_rule_rejected_even_for_nulls() -> None:
    invalid = rule("owner", MaskingStrategy.NONE).model_copy(update={"is_sensitive": True})
    with pytest.raises(ValueError, match="INVALID_COLUMN_CONTRACT"):
        build_pgcrypto_select_expressions((invalid,))
    with pytest.raises(ValueError, match="INVALID_COLUMN_CONTRACT"):
        evaluate_staging_batch(
            [{"owner": None}],
            (invalid,),
            raw_rows=[{"owner": None}],
            hash_salt="local",
            freshness_lag_seconds=0,
        )


def test_bucket_numeric_boundaries() -> None:
    rules = (rule("value", MaskingStrategy.GENERALIZE),)
    # Fraction just below the boundary must stay in the previous bucket.
    rows = apply_masking_rules([{"value": "999." + "9" * 32}], rules, hash_salt="local")
    assert rows == [{"value": "0..999"}]
    for value in ("NaN", "Infinity", "1e1000000"):
        with pytest.raises(ValueError, match="INVALID_BUCKET_INPUT"):
            apply_masking_rules([{"value": value}], rules, hash_salt="local")


class GuardedConnection(Connection):
    blocked_key: str | None = None
    safe_source = True
    safe_logs = True
    extra_read_acl = False

    def execute(
        self, query: sql.SQL | sql.Composed, params: Sequence[object] | None = None, /
    ) -> None:
        super().execute(query, params)
        stmt = query.as_string()
        if "pg_advisory_xact_lock" in stmt and self.blocked_key and params == (self.blocked_key,):
            raise psycopg.errors.LockNotAvailable()
        if self.extra_read_acl and stmt.startswith("SELECT pg_catalog.obj_description"):
            assert "aclexplode(c.relacl)" in stmt and "aclexplode(a.attacl)" in stmt
            # A read grant filters the row only when all privileges are checked.
            self.row = ("known-seal",) if "acl.privilege_type IN" in stmt else None
        if stmt.startswith("SELECT NOT c.relrowsecurity"):
            self.row = (self.safe_source,)
        if stmt.startswith("SELECT current_setting('log_parameter_max_length')"):
            self.row = (self.safe_logs,)


@pytest.mark.parametrize("operation", ["materialize", "inspect"])
def test_compensation_reserves_staging_name(operation: str) -> None:
    c = GuardedConnection({P.raw: 1, P.staging: 2})
    c.blocked_key = "atlasdh:swap:" + P.staging
    m = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt="x" * 32)
    with pytest.raises(ShadowSwapError, match="SWAP_LOCK_TIMEOUT"):
        if operation == "materialize":
            m.materialize(P)
        else:
            with m.inspect(P):
                pytest.fail("reserved generation was inspected")
    keys = [args for query, args in c.commands if "pg_advisory_xact_lock" in query]
    assert keys == [("atlasdh:swap:" + key,) for key in sorted((P.live, P.staging))]
    assert not any(
        q.startswith(("DROP TABLE", "CREATE TABLE", "COMMENT ON")) for q, _ in c.commands
    )
    assert c.rollbacks == 1 and c.closed


@pytest.mark.parametrize("operation", ["source_count", "materialize", "inspect"])
def test_writer_rejects_untrusted_raw_before_loading_key(operation: str) -> None:
    c = GuardedConnection({P.raw: 1, P.staging: 2})
    c.safe_source = False
    m = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt="x" * 32)
    with pytest.raises(ValueError, match="INVALID_RAW_SOURCE"):
        if operation == "source_count":
            m.source_count(P)
        elif operation == "materialize":
            m.materialize(P)
        else:
            with m.inspect(P):
                pytest.fail("untrusted source admitted")
    assert not any(
        q.startswith(("DROP TABLE", "SELECT set_config", "SELECT count", "WITH expected"))
        for q, _ in c.commands
    )
    assert c.closed and c.rollbacks == 1


def test_unsafe_parameter_logging_never_receives_masking_key() -> None:
    key = "test-fixture-masking-key"
    c = GuardedConnection({P.raw: 1, P.staging: 2})
    c.safe_logs = False
    m = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt=key)
    with pytest.raises(ValueError, match="UNSAFE_PARAMETER_LOGGING"):
        m.materialize(P)
    assert c.closed and key not in repr(c.commands)
    init = (DEPLOY / "init-db.sql").read_text()
    for name in ("log_parameter_max_length", "log_parameter_max_length_on_error"):
        assert f"ALTER DATABASE warehouse SET {name} = 0;" in init


def test_local_catalog_cannot_publish_to_shared_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SHARED_KNOWLEDGE_ROOT", str(tmp_path))
    for name in (
        "CONTROL_PLANE_POSTGRES_DSN",
        "WAREHOUSE_WRITER_POSTGRES_DSN",
        "DAGSTER_REQUIRE_POSTGRES",
    ):
        monkeypatch.delenv(name, raising=False)
    with (
        DagsterInstance.ephemeral() as instance,
        build_init_resource_context(instance=instance) as ctx,
    ):
        with pytest.raises(ValueError, match="LOCAL_KNOWLEDGE_ROOT_REQUIRED"):
            governed_runtime(ctx)
        monkeypatch.setenv("DAGSTER_REQUIRE_POSTGRES", "1")
        with pytest.raises(ValueError, match="INCOMPLETE_POSTGRES_CONFIGURATION"):
            governed_runtime(ctx)
    assert not list(tmp_path.iterdir())


def test_dagster_runs_without_bootstrap_credentials_or_root() -> None:
    compose = (DEPLOY / "docker-compose.yml").read_text().split("  dagster-webserver:\n", 1)[1]
    for service in compose.split("  dagster-daemon:\n"):
        assert "      - atlas_internal" not in service and "      - dagster_management" in service
        assert "POSTGRES_PASSWORD" not in service and "POSTGRES_USER" not in service
        assert 'DAGSTER_REQUIRE_POSTGRES: "1"' in service
        for name in (
            "DAGSTER_POSTGRES_DSN",
            "DAGSTER_CONTROL_PLANE_DSN",
            "WAREHOUSE_WRITER_POSTGRES_DSN",
        ):
            assert "${" + name + ":-}" in service
    dockerfile = (DEPLOY / "Dockerfile.dagster").read_text()
    assert dockerfile.rstrip().endswith("USER 10001:10001")
    assert "127.0.0.1:${DAGSTER_PORT" in compose


def test_image_and_runtime_only_include_application_sources() -> None:
    rules = (DEPLOY / "Dockerfile.dagster.dockerignore").read_text().splitlines()
    assert {r for r in rules if r.startswith("!")} == {
        "!pyproject.toml",
        "!uv.lock",
        "!services/**/*.py",
    }
    compose = (DEPLOY / "docker-compose.yml").read_text().split("  dagster-webserver:\n", 1)[1]
    assert ":/workspace" not in compose


@pytest.mark.parametrize("step", ["materialize", "inspect", "publish"])
def test_third_party_read_acl_cannot_cross_publish_boundary(step: str) -> None:
    c = GuardedConnection({P.raw: 1, P.staging: 2})
    c.extra_read_acl = True
    m = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt="x" * 32)
    m.generations[P.staging] = 2
    with pytest.raises(QualityGateFailedError, match="MASKING_NOT_VERIFIED"):
        if step == "materialize":
            m.materialize(P)
        elif step == "inspect":
            with m.inspect(P):
                pytest.fail("stage with foreign grant admitted")
        else:
            PostgresWarehouseShadowSwapper(lambda: c).atomic_swap(
                staging_table=P.staging,
                target_derived_table=P.live,
                swap_token="a" * 32,
                quality_seal="known-seal",
            )
    assert c.closed and c.rollbacks == 1
    assert not any(
        q.startswith(("ALTER TABLE", "DROP TABLE", "COMMENT ON TABLE")) for q, _ in c.commands
    )


def test_hmac_unicode_and_short_mask_contract() -> None:
    import hashlib
    import hmac

    rules = (rule("id", MaskingStrategy.PGCRYPTO_HMAC), rule("owner", MaskingStrategy.PARTIAL_MASK))
    raw = [{"id": "数据", "owner": "张三"}]
    rows = apply_masking_rules(raw, rules, hash_salt="test")
    assert rows == [
        {"id": hmac.new(b"test", "数据".encode(), hashlib.sha256).hexdigest(), "owner": "****"}
    ]
    assert evaluate_staging_batch(
        rows, rules, raw_rows=raw, hash_salt="test", freshness_lag_seconds=0
    ).masking_verified
    assert "public.hmac" in build_pgcrypto_select_expressions(rules)[0]


def test_catalog_numeric_projection_cannot_carry_free_text() -> None:
    raw = [
        {
            "customer_phone_hash": "123",
            "region": "east",
            "amount": "private address",
            "refund_amount": 0,
        }
    ]
    rows = apply_masking_rules(raw, P.asset.schema_columns, hash_salt="local")
    result = evaluate_staging_batch(
        rows, P.asset.schema_columns, raw_rows=raw, hash_salt="local", freshness_lag_seconds=0
    )
    assert not result.masking_verified and result.findings[0].column_name == "amount"
    c = GuardedConnection({P.raw: 1, P.staging: 2})
    m = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt="x" * 32)
    m.materialize(P)
    sql_check, params = next(
        (q, args) for q, args in c.commands if q.startswith("SELECT NOT c.relrowsecurity")
    )
    assert params is not None
    _, text_columns, numeric_columns, bigint_columns, _ = params
    assert text_columns == ["customer_phone_hash", "region"]
    assert numeric_columns == ["amount", "refund_amount"]
    assert bigint_columns == []
    assert "'numeric','int2','int4','int8','float4','float8'" in sql_check
