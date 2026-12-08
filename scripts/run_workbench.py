"""Launch the governed local services and clean up all owned processes on exit."""

import argparse
import json
import os
import secrets
import select
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from threading import Event, Thread
from types import FrameType, TracebackType
from typing import Any, Self

import httpx
import uvicorn
from starlette.types import ASGIApp

from services.control_plane.auth.jwt_auth import JwtAuthConfig
from services.control_plane.main import create_control_plane_app
from services.data_mcp.server import create_data_mcp_app
from services.knowledge_sync.bridge import LocalSharedKnowledgeWriter, SubprocessAtlasRagSyncRunner
from services.workbench.accounts import AccountDirectory
from services.workbench.contracts import WorkbenchConfig
from services.workbench.runtime import WorkbenchRuntime

HOST = "127.0.0.1"
FALLBACK = "/home/melon/projects/AtlasRAG/.worktrees/stage-13-enterprise-mcp/.venv/bin/atlasrag"


def executable_path() -> str:
    name = os.getenv("ATLASRAG_EXECUTABLE") or FALLBACK
    path = shutil.which(name)
    if not path:
        raise RuntimeError("未找到本地知识服务，请配置 ATLASRAG_EXECUTABLE。")
    return os.path.abspath(path)


class WorkbenchStack:
    def __init__(
        self,
        *,
        control_port: int = 8100,
        data_port: int = 8101,
        rag_port: int = 8102,
        dagster_port: int = 3000,
        no_dagster: bool = False,
        owner_pid: int | None = None,
        accounts: AccountDirectory | None = None,
        rag_mcp_url: str | None = None,
        jwt_secret_env: str = "ATLAS_JWT_SECRET",
        knowledge_dir: Path | None = None,
    ) -> None:
        self.knowledge_dir, self.jwt_secret_env = knowledge_dir, jwt_secret_env
        if rag_mcp_url and knowledge_dir is None:
            raise ValueError("共享运行模式需要知识目录")
        self.accounts = accounts
        self.config = WorkbenchConfig(
            control_port=control_port,
            data_port=data_port,
            rag_port=rag_port,
            rag_mcp_url=rag_mcp_url,
            dagster_port=None if no_dagster else dagster_port,
        )
        ports = [
            p
            for p in (
                control_port,
                data_port,
                None if rag_mcp_url else rag_port,
                self.config.dagster_port,
            )
            if p is not None
        ]
        if len(ports) != len(set(ports)):
            raise ValueError("服务端口必须互不相同。")
        self.stack = ExitStack()
        self._owner_pid = owner_pid
        self._owner_fd: int | None = None
        self.processes: list[subprocess.Popen[bytes]] = []
        self.threads: list[Thread] = []
        self.url = f"http://{HOST}:{control_port}"

    def _start_supervisor(self) -> Path:
        supervisor = subprocess.Popen(
            [sys.executable, "-I", str(Path(__file__).with_name("workbench_supervisor.py"))],
            env={"PATH": os.defpath, "LANG": "C.UTF-8"},
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            start_new_session=True,
        )
        self.processes.append(supervisor)
        assert supervisor.stdin is not None and supervisor.stdout is not None
        channel, reply = supervisor.stdin, supervisor.stdout

        def stop() -> None:
            try:
                channel.close()
            finally:
                reply.close()
                supervisor.wait(timeout=15)

        self.stack.callback(stop)
        self._commands, self._reply = channel, reply
        directory = reply.readline().decode().strip()
        if not directory:
            raise RuntimeError("本地运行目录初始化失败")
        self.scratch = Path(directory)
        return self.scratch

    def _child(self, argv: list[str], env: dict[str, str]) -> None:
        self._commands.write(json.dumps((argv, env)).encode() + b"\n")
        self._commands.flush()
        if self._reply.readline() != b"READY\n":
            raise RuntimeError("本地服务启动失败")

    def _run_sync(
        self, argv: list[str], *, pass_fds: tuple[int, ...], timeout: float, **options: Any
    ) -> subprocess.CompletedProcess[bytes]:
        # Keep the bridge's pinned input directory and sealed receipt fd. The
        # out-of-process watcher enforces the deadline even if this process dies.
        parent = os.pidfd_open(os.getpid())
        try:
            (directory,) = pass_fds
            proc = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    str(Path(__file__).with_name("workbench_supervisor.py")),
                    "sync",
                    str(parent),
                    str(directory),
                    str(timeout),
                    *argv,
                ],
                pass_fds=(parent, directory),
                cwd=self.scratch,
                start_new_session=True,
                **options,
            )
            if proc.returncode == 124:
                raise subprocess.TimeoutExpired(argv[0], timeout)
            return proc
        finally:
            os.close(parent)

    def _serve(self, app: ASGIApp, port: int) -> None:
        sock = self.stack.enter_context(socket.socket())
        sock.bind((HOST, port))
        server = uvicorn.Server(
            uvicorn.Config(
                app,
                ws="none",
                log_level="warning",
                proxy_headers=False,
                timeout_graceful_shutdown=6,
            )
        )
        thread = Thread(target=server.run, kwargs={"sockets": [sock]}, name=f"workbench-{port}")
        thread.start()
        self.threads.append(thread)

        def stop() -> None:
            server.should_exit = True
            thread.join(12)
            if thread.is_alive():
                raise RuntimeError("服务停机超时")

        self.stack.callback(stop)

    def _ready(self, url: str, accepted: tuple[int, ...] = (200,)) -> None:
        deadline = time.monotonic() + 45
        with httpx.Client(trust_env=False, timeout=1) as client:
            while time.monotonic() < deadline:
                self.check_alive()
                try:
                    with client.stream("GET", url) as response:
                        if response.status_code in accepted:
                            return
                except httpx.TransportError:
                    pass
                time.sleep(0.08)
        raise RuntimeError(f"服务就绪超时 {url}")

    def check_alive(self) -> None:
        if self._owner_fd is not None and select.select([self._owner_fd], [], [], 0)[0]:
            raise RuntimeError("本地工作台的启动任务已结束。")
        if any(p.poll() is not None for p in self.processes) or any(
            not t.is_alive() for t in self.threads
        ):
            raise RuntimeError("本地服务已退出，请检查可执行文件及端口。")

    def _new_auth_config(self) -> JwtAuthConfig:
        return JwtAuthConfig(signing_secret=secrets.token_hex(32))

    def __enter__(self) -> Self:
        try:
            if self._owner_pid is not None:
                self._owner_fd = os.pidfd_open(self._owner_pid)
                self.stack.callback(os.close, self._owner_fd)
            exe = executable_path()
            # Refuse occupied endpoints before launching or sending credentials.
            with ExitStack() as reservations:
                for port in (
                    self.config.control_port,
                    self.config.data_port,
                    None if self.config.rag_mcp_url else self.config.rag_port,
                    self.config.dagster_port,
                ):
                    if port is not None:
                        reservations.enter_context(socket.socket()).bind((HOST, port))
            base = self._start_supervisor()
            self.root = (
                self.knowledge_dir.absolute()
                if self.config.rag_mcp_url and self.knowledge_dir
                else base / "knowledge"
            )
            rag_auth = None
            if self.config.rag_mcp_url:
                key = os.environ.get(self.jwt_secret_env, "")
                if len(key.strip().encode()) < 32:
                    raise ValueError("共享运行模式需要配置独立的 MCP 签名密钥")
                try:
                    rag_auth = JwtAuthConfig(signing_secret=key)
                except ValueError:
                    raise ValueError("共享 MCP 签名配置无效") from None

            home = base / "dagster"
            home.mkdir(mode=0o700)
            (home / "dagster.yaml").write_text("telemetry:\n  enabled: false\n")
            self.runtime = WorkbenchRuntime(
                self.root,
                hash_salt=secrets.token_hex(32),
                reuse_manifest=bool(self.config.rag_mcp_url),
                snapshot_directory=base,
            )
            self.stack.callback(self.runtime.warehouse.close)
            auth = self._new_auth_config()
            c = self.config
            env = {"HOME": str(base), "LANG": "C.UTF-8", "PATH": os.environ.get("PATH", os.defpath)}
            if c.rag_mcp_url:
                self._ready(c.rag_mcp_url, (200, 401, 403, 405, 406))
            else:
                rag = {
                    "ENABLED": "true",
                    "AUTH_MODE": "HS256_SHARED_SECRET",
                    "HS256_SECRET": auth.signing_secret,
                    "ISSUER": auth.issuer,
                    "AUDIENCE": "atlas-rag-mcp",
                    "DOMAINS_CLAIM": "authorized_domains",
                    "CLEARANCE_CLAIM": "clearance",
                    "ROLES_CLAIM": "roles",
                    "PRINCIPAL_ID_CLAIM": "principal_id",
                    "MAX_TOKEN_TTL_SECONDS": "300",
                }
                self._child(
                    [
                        exe,
                        "mcp-serve",
                        "--host",
                        HOST,
                        "--port",
                        str(c.rag_port),
                        "--knowledge-dir",
                        str(self.root),
                    ],
                    env | {"ATLASRAG_MCP_" + k: v for k, v in rag.items()},
                )
                self._ready(f"http://{HOST}:{c.rag_port}/mcp", (401, 403, 405))
            self._serve(
                create_data_mcp_app(
                    auth,
                    uow_factory=self.runtime.uow,
                    warehouse_executor=self.runtime.warehouse,
                    show_local_query_plan=True,
                ),
                c.data_port,
            )
            self._ready(f"http://{HOST}:{c.data_port}/healthz")
            if c.dagster_port:
                self._child(
                    [
                        str(Path(sys.executable).parent / "dagster-webserver"),
                        "-m",
                        "services.orchestrator.definitions",
                        "-h",
                        HOST,
                        "-p",
                        str(c.dagster_port),
                    ],
                    env | {"DAGSTER_HOME": str(home), "ATLASRAG_SYNC_EXECUTABLE": exe},
                )
                self._ready(f"http://{HOST}:{c.dagster_port}/server_info")
            self._serve(
                create_control_plane_app(
                    auth,
                    self.runtime.uow,
                    shadow_swapper=self.runtime.warehouse,
                    knowledge_writer=LocalSharedKnowledgeWriter(self.root),
                    atlasrag_sync_runner=SubprocessAtlasRagSyncRunner(
                        self.root, exe, runner=self._run_sync, scratch_dir=base
                    ),
                    workbench_enabled=True,
                    rag_auth_config=rag_auth,
                    workbench_accounts=self.accounts,
                    workbench_config=c,
                    workbench_stager=self.runtime,
                ),
                c.control_port,
            )
            self._ready(self.url + "/")
            return self
        except BaseException:
            self.stack.close()
            raise

    def __exit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.stack.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="AtlasDataHub 本地一体化工作台")
    for name, port in (("control", 8100), ("data", 8101), ("rag", 8102), ("dagster", 3000)):
        parser.add_argument("--" + name + "-port", type=int, default=port)
    parser.add_argument("--rag-mcp-url", default=os.getenv("ATLASRAG_MCP_URL"))
    parser.add_argument("--jwt-secret-env", default="ATLAS_JWT_SECRET")
    parser.add_argument("--knowledge-dir", type=Path, default=os.getenv("SHARED_KNOWLEDGE_ROOT"))
    parser.add_argument("--no-dagster", action="store_true")
    parser.add_argument("--owner-pid", type=int, help=argparse.SUPPRESS)
    stop = Event()

    def shutdown(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, shutdown)
    args = parser.parse_args()
    accounts = AccountDirectory(
        announce=(lambda name, password: print(f"{name}  {password}", flush=True))
        if sys.stdout.isatty()
        else None
    )
    with WorkbenchStack(**vars(args), accounts=accounts) as stack:
        c = stack.config
        print(
            f"治理与智能问数工作台  {stack.url}/\n结构化数据 MCP  http://{HOST}:{c.data_port}/mcp\n制度知识 MCP  {c.rag_mcp_url or f'http://{HOST}:{c.rag_port}/mcp'}",
            flush=True,
        )
        if c.dagster_port:
            print(f"Dagster 编排台  http://{HOST}:{c.dagster_port}", flush=True)
        while not stop.wait(0.5):
            stack.check_alive()


if __name__ == "__main__":
    main()
