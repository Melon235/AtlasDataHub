"""One Uvicorn listener and one local pool per OS process, sharing a real Data MCP listener."""

import asyncio
import json
import multiprocessing
import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from multiprocessing.connection import Connection
from time import monotonic

import httpx
from fastapi import FastAPI

from services.assistant.llm_adapter import OpenAiCompatibleLlmConfig, OpenAiCompatibleSynthesizer
from services.assistant.service import AssistantOrchestrationService
from services.control_plane.auth.jwt_auth import JwtAuthService
from services.control_plane.database import ControlPool
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import McpTargetAudience
from services.control_plane.services.reports import ReportService
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from services.mcp_clients.transport import McpEndpointConfig
from tests.stage5a.test_dual_repo_real_http_e2e import serve
from tests.stage10.fixtures import Document
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import MINTER, RAG

CONFIG = AUTH.model_copy(update={"user_token_ttl_seconds": 3600})
ISSUER = JwtAuthService(CONFIG)


@dataclass(frozen=True, repr=False)
class Network:
    dsn: str
    metrics: str
    data_url: str
    replicas: int
    http_slots: int
    query_slots: int


def data_client(url: str) -> DataMcpClient:
    return DataMcpClient(
        McpEndpointConfig(
            endpoint_url=url + "/mcp",
            target_audience=McpTargetAudience.DATA_MCP,
            timeout_seconds=10.0,
        ),
        MINTER,
    )


async def _provider(req: httpx.Request) -> httpx.Response:
    assert req.headers["X-Client-Request-Id"]
    await asyncio.sleep(0.08)
    message = json.dumps({"answer_markdown": "请按制度 L1 核对。", "web_invoked": False})
    return httpx.Response(
        200, json={"choices": [{"message": {"content": message}}], "usage": {"total_tokens": 37}}
    )


def replica(plan: Network, pipe: Connection) -> None:
    os.environ.update(
        ATLAS_METRICS_TOKEN=plan.metrics,
        ATLAS_HTTP_INFLIGHT=str(plan.http_slots // plan.replicas),
        ATLAS_QUERY_INFLIGHT=str(plan.query_slots // plan.replicas),
    )
    pool = ControlPool(plan.dsn, size=12 // plan.replicas)
    data = data_client(plan.data_url)
    docs = AtlasRagMcpClient(RAG, MINTER, transport=httpx.MockTransport(Document()))
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, endpoint_url="http://127.0.0.1/completions", model="local-test"
    )
    model = OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(_provider))
    assistant = AssistantOrchestrationService(
        DualMcpFanOutCoordinator(data, docs), data, pool.uow, model
    )
    reports = ReportService(pool.uow, lambda: (data, docs))
    app = create_control_plane_app(
        CONFIG,
        pool.uow,
        shared_sessions=True,
        assistant_service=assistant,
        report_service=reports,
        llm_config=cfg,
    )
    # Injected clients belong to this lifespan and close on their listener's event loop.
    original = app.router.lifespan_context

    @asynccontextmanager
    async def context(api: FastAPI) -> AsyncIterator[None]:
        pool.open()
        try:
            async with data, docs, original(api):
                yield
        finally:
            pool.close()

    app.router.lifespan_context = context
    with pipe, serve(app) as url:
        pipe.send((url, os.getpid()))
        if not pipe.poll(3600) or pipe.recv() != "stop":
            raise RuntimeError("Replica parent did not finish")


@contextmanager
def listeners(plan: Network) -> Iterator[list[str]]:
    if plan.replicas not in (1, 2, 4):
        raise ValueError("Use 1, 2 or 4 replicas")
    spawn = multiprocessing.get_context("spawn")
    workers = []
    ready = []
    try:
        for _ in range(plan.replicas):
            host, child = spawn.Pipe()
            process = spawn.Process(target=replica, args=(plan, child))
            process.start()
            child.close()
            workers.append((process, host))
        deadline = monotonic() + 75
        for proc, pipe in workers:
            assert pipe.poll(max(0, deadline - monotonic()))
            url, pid = pipe.recv()
            assert pid == proc.pid and pid != os.getpid() and url.startswith("http://127.0.0.1:")
            ready.append(url)
        assert len(set(ready)) == plan.replicas
        yield ready
    finally:
        disconnected = False
        for proc, pipe in workers:
            try:
                if proc.is_alive():
                    pipe.send("stop")
            except (BrokenPipeError, EOFError, ConnectionResetError):
                disconnected = True
            finally:
                pipe.close()
        for proc, _ in workers:
            proc.join(timeout=15)
            if proc.is_alive():
                proc.terminate()
                proc.join(10)
        assert not disconnected and all(proc.exitcode == 0 for proc, _ in workers)
