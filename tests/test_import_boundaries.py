from pathlib import Path

import pytest

from scripts.check_import_boundaries import check_repository


@pytest.mark.parametrize("module", ["state", "graph", "planner", "synthesizer"])
@pytest.mark.parametrize(
    "statement",
    [
        "import httpx",
        "from services.mcp_clients import fanout",
        "from .. import warehouse",
        "import socket",
    ],
)
def test_assistant_domain_imports(tmp_path: Path, module: str, statement: str) -> None:
    file = tmp_path / f"services/assistant/{module}.py"
    file.parent.mkdir(parents=True)
    file.write_text(statement)
    assert check_repository(tmp_path)


@pytest.mark.parametrize(
    "module",
    ["psycopg", "httpx", "fastapi", "starlette", "uvicorn", "dagster", "redis", "atlasrag"],
)
def test_staging_masking_domain_imports(tmp_path: Path, module: str) -> None:
    source = tmp_path / "services/orchestrator/masking.py"
    source.parent.mkdir(parents=True)
    source.write_text(f"import {module}\n")
    assert check_repository(tmp_path)
