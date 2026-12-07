"""Offline checks for workbench trust boundaries and launcher ownership."""

import json
import secrets
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from contextlib import ExitStack
from pathlib import Path

import httpx
import pytest

from scripts.run_workbench import WorkbenchStack, executable_path
from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthError, JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.seed import PRESET_PRINCIPALS

SESSION = "/api/auth/login"
LOGIN = {"username": "admin.gov", "password": "fixture-admin.gov"}
STAGE = "/api/workbench/pipelines/stage"
URL = "http://127.0.0.1:8100"


@pytest.mark.parametrize("path", [SESSION, STAGE])
async def test_local_posts_bound_before_json(path: str) -> None:
    store = InMemoryControlPlaneStore()
    app = create_control_plane_app(
        JwtAuthConfig(signing_secret=secrets.token_hex(32)),
        lambda: InMemoryControlPlaneUnitOfWork(store),
        workbench_enabled=True,
    )
    transport = httpx.ASGITransport(app=app, client=("::ffff:127.0.0.1", 1234))
    async with httpx.AsyncClient(transport=transport, base_url=URL) as client:
        token = (await client.post(SESSION, json=LOGIN)).json()["access_token"]
        headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
        read = 0

        async def chunks() -> AsyncIterator[bytes]:
            nonlocal read
            for _ in range(3):
                read += 1
                yield b" " * 600

        assert (
            await client.post(
                path, headers=headers | {"Sec-Fetch-Site": "cross-site"}, content=chunks()
            )
        ).status_code == 403
        assert read == 0
        assert (
            await client.post(path, headers=headers | {"Content-Length": "1200"}, content=chunks())
        ).status_code == 413
        assert read == 0
        assert (await client.post(path, headers=headers, content=chunks())).status_code == 413
        assert read == 2
        if path == STAGE:
            assert (await client.post(path, content=chunks())).status_code == 401
            assert read == 2


@pytest.mark.parametrize("explicit", [False, True])
async def test_workbench_cannot_issue_with_host_key(
    monkeypatch: pytest.MonkeyPatch, explicit: bool
) -> None:
    key = secrets.token_hex(32)
    monkeypatch.setenv("ATLAS_JWT_SECRET", key)
    app = create_control_plane_app(
        JwtAuthConfig(signing_secret=key) if explicit else None, workbench_enabled=True
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=URL) as client:
        reply = await client.post(SESSION, json=LOGIN)
        assert reply.status_code == 503 and "access_token" not in reply.json()


async def test_local_token_never_falls_back_to_deployment_storage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected(*args: object, **kwargs: object) -> None:
        pytest.fail("accessed deployment connection factory")

    monkeypatch.setenv("CONTROL_PLANE_POSTGRES_DSN", "dbname=control_plane")
    monkeypatch.setattr("services.control_plane.main.psycopg.connect", unexpected)
    app = create_control_plane_app(
        JwtAuthConfig(signing_secret=secrets.token_hex(32)), workbench_enabled=True
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=URL) as client:
        reply = await client.post(SESSION, json=LOGIN)
        assert (
            reply.status_code == 503 and reply.json()["reason_code"] == "PERSISTENCE_UNCONFIGURED"
        )


def test_empty_domain_principal_rejected_at_issuance() -> None:
    auth = JwtAuthService(JwtAuthConfig(signing_secret=secrets.token_hex(32)))
    with pytest.raises(JwtAuthError) as denied:
        auth.issue_user_token(
            PRESET_PRINCIPALS["admin"].model_copy(update={"authorized_domains": ()})
        )
    assert denied.value.status_code == 403


def _await_file(path: Path) -> str:
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        if path.exists() and (value := path.read_text()).endswith("\n"):
            return value.strip()
        time.sleep(0.04)
    pytest.fail("worker readiness timed out")


@pytest.mark.parametrize("operation", ["service", "sync"])
def test_owner_death_reaps_detached_descendants_and_directory(
    tmp_path: Path, operation: str
) -> None:
    # These inert helpers only report readiness and wait. Signal only the owner
    # started by this test, and check both independently sessioned generations.
    owner_code = """
import os, sys, time
from pathlib import Path
from scripts.run_workbench import WorkbenchStack
stack = WorkbenchStack(no_dagster=True)
base = stack._start_supervisor()
print(base, file=open(sys.argv[1], 'w'))
command = [sys.executable, '-c', sys.argv[2], sys.argv[3]]
if sys.argv[4] == 'sync':
    stack.root = base / 'knowledge'
    stack._run_sync(command, pass_fds=(os.open(base, os.O_RDONLY),), timeout=60)
else:
    stack._child(command, {})
time.sleep(30)
"""
    worker_code = """
import os, subprocess, sys, time
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)
with open(sys.argv[1], 'w') as marker:
    print(os.getpid(), child.pid, file=marker)
time.sleep(30)
"""
    location, marker = tmp_path / "location", tmp_path / "workers"
    owner = subprocess.Popen(
        [sys.executable, "-c", owner_code, str(location), worker_code, str(marker), operation]
    )
    try:
        pids = [int(pid) for pid in _await_file(marker).split()]
        base = Path(_await_file(location))
        assert base.stat().st_mode & 0o777 == 0o700
    finally:
        owner.kill()
        owner.wait(timeout=5)
    deadline = time.monotonic() + 12
    children = [Path(f"/proc/{pid}") for pid in pids]
    while time.monotonic() < deadline and (base.exists() or any(p.exists() for p in children)):
        time.sleep(0.05)
    assert not base.exists()
    assert all(not child.exists() for child in children)


def test_worker_does_not_discover_launch_directory_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text("WORKBENCH_TEST_SENTINEL=fixture\n")
    monkeypatch.chdir(tmp_path)
    marker = tmp_path / "result"
    worker = """
import json, os, sys, time
from dagster._core.secrets.env_file import get_env_var_dict
with open(sys.argv[1], 'w') as result:
    print(json.dumps([os.getcwd(), 'WORKBENCH_TEST_SENTINEL' in get_env_var_dict(os.getcwd())]), file=result)
time.sleep(25)
"""
    stack = WorkbenchStack(no_dagster=True)
    with stack.stack:
        base = stack._start_supervisor()
        stack._child([sys.executable, "-I", "-c", worker, str(marker)], {})
        assert json.loads(_await_file(marker)) == [str(base), False]


def test_real_workbench_fullstack_loopback_outer_owner_exit() -> None:
    try:
        executable_path()
    except RuntimeError:
        pytest.skip("本地知识服务可执行文件不可用")
    with ExitStack() as held:
        ports: list[int] = []
        for _ in range(4):
            try:
                sock = held.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
            except PermissionError:
                pytest.skip("loopback unavailable in this sandbox")
            ports.append(sock.getsockname()[1])
    with subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE
    ) as owner:
        stack = WorkbenchStack(
            control_port=ports[0],
            data_port=ports[1],
            rag_port=ports[2],
            dagster_port=ports[3],
            owner_pid=owner.pid,
        )
        with pytest.raises(RuntimeError, match="启动任务已结束"), stack:
            assert httpx.get(stack.url + "/healthz", trust_env=False).is_success
            owner.kill()
            owner.wait(timeout=3)
            stack.check_alive()
        assert not stack.root.exists()
        assert all(p.poll() is not None for p in stack.processes)
        assert all(not thread.is_alive() for thread in stack.threads)
