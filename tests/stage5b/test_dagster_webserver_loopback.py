import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from services.orchestrator.definitions import defs


def test_real_dagster_webserver_loopback(tmp_path: Path) -> None:
    try:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
    except PermissionError:
        pytest.skip("loopback unavailable in this sandbox")
    (tmp_path / "dagster.yaml").write_text("telemetry:\n  enabled: false\n")
    cli = Path(sys.executable).parent / "dagster-webserver"
    with (tmp_path / "server.log").open("wb") as output:
        proc = subprocess.Popen(
            [
                str(cli),
                "-m",
                "services.orchestrator.definitions",
                "-h",
                "127.0.0.1",
                "-p",
                str(port),
            ],
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env={
                "DAGSTER_HOME": str(tmp_path),
                "PATH": os.environ["PATH"],
                "HOME": str(tmp_path),
                "LANG": "C.UTF-8",
            },
        )
        try:
            with httpx.Client(
                base_url=f"http://127.0.0.1:{port}", timeout=4, trust_env=False
            ) as client:
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline:
                    assert proc.poll() is None
                    try:
                        if client.get("/server_info").status_code == 200:
                            break
                    except httpx.ConnectError:
                        pass
                    time.sleep(0.1)
                else:
                    pytest.fail("Webserver readiness timeout")
                query = """{ repositoriesOrError { ... on RepositoryConnection { nodes {
                    assetNodes { assetKey {path} assetChecksOrError { ... on AssetChecks { checks {name blocking} } } }
                } } } }"""
                reply = client.post("/graphql", json={"query": query})
                reply.raise_for_status()
                data = reply.json()
                assert "errors" not in data
                nodes = data["data"]["repositoriesOrError"]["nodes"][0]["assetNodes"]
                assert {tuple(n["assetKey"]["path"]) for n in nodes} == {
                    tuple(s.key.path) for s in defs.resolve_all_asset_specs()
                }
                checks = [c for n in nodes for c in n["assetChecksOrError"]["checks"]]
                assert len(checks) == 3 and all(c["blocking"] for c in checks)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
