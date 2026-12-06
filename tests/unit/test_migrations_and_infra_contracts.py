"""Offline verification tests for Alembic migrations, infrastructure configs, and repo boundaries."""

import io
from contextlib import redirect_stdout
from pathlib import Path

from alembic import command
from alembic.config import Config

from scripts.check_forbidden_tracked_files import is_forbidden
from scripts.check_import_boundaries import check_repository

REPO_ROOT = Path(__file__).resolve().parents[2]

EXPECTED_CONTROL_PLANE_TABLES = (
    "domains",
    "data_assets",
    "asset_bindings",
    "semantic_metrics",
    "rbac_policies",
    "asset_quality_snapshots",
    "audit_traces",
)


def test_alembic_initial_migration_compiles_all_seven_tables_offline() -> None:
    alembic_cfg = Config(str(REPO_ROOT / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))

    upgrade_buf = io.StringIO()
    with redirect_stdout(upgrade_buf):
        command.upgrade(alembic_cfg, "head", sql=True)
    rendered_upgrade_sql = upgrade_buf.getvalue()

    assert "CREATE EXTENSION IF NOT EXISTS pg_trgm" in rendered_upgrade_sql
    for table_name in EXPECTED_CONTROL_PLANE_TABLES:
        assert f"CREATE TABLE {table_name}" in rendered_upgrade_sql

    assert "governing_doc_content_hash TEXT NOT NULL" in rendered_upgrade_sql
    assert "ck_audit_traces_adr003_no_web CHECK (web_invoked = false)" in rendered_upgrade_sql

    downgrade_buf = io.StringIO()
    with redirect_stdout(downgrade_buf):
        command.downgrade(alembic_cfg, "20261203_0001:base", sql=True)
    rendered_downgrade_sql = downgrade_buf.getvalue()
    for table_name in EXPECTED_CONTROL_PLANE_TABLES:
        assert f"DROP TABLE IF EXISTS {table_name}" in rendered_downgrade_sql


def test_init_db_sql_enforces_four_databases_extensions_and_warehouse_ro() -> None:
    init_sql = (REPO_ROOT / "deploy" / "init-db.sql").read_text(encoding="utf-8")

    for db_name in ("control_plane", "warehouse", "dagster", "atlasrag"):
        assert f"CREATE DATABASE {db_name}" in init_sql

    assert "CREATE EXTENSION IF NOT EXISTS pg_trgm;" in init_sql
    assert "CREATE EXTENSION IF NOT EXISTS pgcrypto;" in init_sql
    assert "warehouse_ro" in init_sql
    assert "ALTER ROLE warehouse_ro SET statement_timeout = '5000ms';" in init_sql
    assert "ALTER ROLE warehouse_ro SET default_transaction_read_only = on;" in init_sql
    assert "REVOKE ALL ON SCHEMA raw_restricted FROM PUBLIC, warehouse_ro;" in init_sql


def test_docker_compose_aligns_infra_versions_profiles_and_adr003() -> None:
    compose_text = (REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8")

    assert "postgres:17.8-alpine" in compose_text
    assert "redis:8.2.10-alpine" in compose_text
    assert "milvusdb/milvus:v2.6.20" in compose_text

    for profile in ('"core"', '"rag"', '"orchestrator"', '"full"'):
        assert profile in compose_text

    assert "mem_limit:" in compose_text
    assert "searxng" not in compose_text.lower()


def test_import_boundary_checker_blocks_cross_repo_atlasrag_imports(tmp_path: Path) -> None:
    # 1. Real repository must have zero violations
    assert check_repository(REPO_ROOT) == []

    # 2. Synthetic cross-repo import must be caught deterministically
    bad_service_dir = tmp_path / "services" / "control_plane"
    bad_service_dir.mkdir(parents=True)
    bad_file = bad_service_dir / "illegal_bridge.py"
    bad_file.write_text("from atlasrag.domain.evidence import LocalProvenance\n", encoding="utf-8")

    violations = check_repository(tmp_path)
    assert len(violations) == 1
    assert "atlasrag" in violations[0].message


def test_forbidden_git_paths() -> None:
    for path in (
        ".env",
        "sub/.env.example",
        "deploy/.env.production",
        "sub/.venv/bin/python",
        "venv/lib/x",
        "lib/foo.egg-info/PKG-INFO",
        "app/__pycache__/x.pyc",
        "logs/app.log",
        "sub/redis_data/database",
        "build/generated",
        "weights/model.ONNX",
    ):
        assert is_forbidden(path), path
    for path in (
        ".env.example",
        "deploy/.env.example",
        "services/control_plane/main.py",
        "docs/stages/stage-01.5-backup-report.md",
        "uv.lock",
    ):
        assert not is_forbidden(path), path
