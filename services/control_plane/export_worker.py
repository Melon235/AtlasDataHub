"""Dedicated, isolated report exporter. Each turn consumes at most one page or verification."""

import argparse
import asyncio
import logging
import os
import signal

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthError, JwtAuthService
from services.control_plane.database import ControlPool
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.schemas.contracts import McpTargetAudience
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.jobs import LeaseLost
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import McpEndpointConfig


async def _run(once: bool) -> int:
    try:
        auth = JwtAuthConfig.from_env()
        cipher = ExportCipher.from_env(auth)
        endpoint = McpEndpointConfig(
            endpoint_url=os.environ.get("DATA_MCP_URL", ""),
            target_audience=McpTargetAudience.DATA_MCP,
            timeout_seconds=8.0,
        )
        pool = ControlPool(os.environ.get("CONTROL_PLANE_POSTGRES_DSN", ""))
    except (ValueError, PersistenceError, JwtAuthError):
        logging.error("Export worker configuration unavailable")
        return 2

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    pool.open()
    try:
        async with DataMcpClient(endpoint, JwtAuthService(auth)) as client:
            worker = ExportWorker(pool.uow, client, cipher)
            while not stop.is_set():
                wait = 0.5
                try:
                    active = await worker.tick()
                except LeaseLost:
                    logging.warning("Export interrupted or lease transferred")
                    active = False
                except PersistenceError:
                    logging.error(
                        "Export state not confirmed. Recovery will use the stored checkpoint."
                    )
                    if once:
                        return 1
                    wait, active = 2.0, False
                if once:
                    return 0
                if not active:
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=wait)
                    except TimeoutError:
                        continue
    finally:
        pool.close()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(sig)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Run one export turn.")
    return asyncio.run(_run(parser.parse_args().once))


if __name__ == "__main__":
    raise SystemExit(main())
