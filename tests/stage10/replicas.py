"""Watch an atomic publication and an account revocation through independent ASGI lifespans."""

import multiprocessing
import os
import secrets
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from threading import Barrier

from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import control_uow
from services.control_plane.main import create_control_plane_app
from tests.stage10.fixtures import staff

_barrier: Barrier


def _init(barrier: Barrier) -> None:
    global _barrier
    _barrier = barrier


def _observer(report: str, secret: str, bearer: str) -> tuple[int, int]:
    config = JwtAuthConfig(signing_secret=secret)
    with TestClient(create_control_plane_app(config, shared_sessions=True)) as api:
        root = "/api/v1/reports/" + report
        headers = {"Authorization": bearer}

        def read(suffix: str = "") -> tuple[int, int]:
            r = api.get(root + suffix, headers=headers)
            assert r.status_code == 200
            data = r.json()
            return data["sequence"], data["amount_cents"]

        try:
            assert read() == (1, 20000)
            _barrier.wait()
            for _ in range(12):
                assert read() in {(1, 20000), (2, 18000)}
            _barrier.wait()
            assert read() == (2, 18000) and read("/versions/1") == (1, 20000)
            _barrier.wait()
            _barrier.wait()
            return os.getpid(), api.get(root + "/versions/1", headers=headers).status_code
        except BaseException:
            _barrier.abort()
            raise


def check_readers(ref: str, release: Callable[[], None]) -> None:
    secret = secrets.token_hex(32)
    sessions = SharedSessions(
        control_uow, lambda: JwtAuthService(JwtAuthConfig(signing_secret=secret))
    )
    tokens = ["Bearer " + sessions.issue(staff(f"observer{i}")).access_token for i in range(2)]
    admin = "Bearer " + sessions.issue(staff("supervisor", "platform-admin")).access_token
    ctx = multiprocessing.get_context("spawn")
    gate = ctx.Barrier(3, timeout=40)
    with ProcessPoolExecutor(2, mp_context=ctx, initializer=_init, initargs=(gate,)) as processes:
        futures = [processes.submit(_observer, ref, secret, t) for t in tokens]
        try:
            gate.wait()
            release()
            gate.wait()
            gate.wait()
            sessions.revoke(admin, "observer0")
            gate.wait()
            results = [f.result(timeout=30) for f in futures]
            assert len({pid for pid, _ in results}) == 2
            assert [status for _, status in results] == [401, 200]
        finally:
            gate.abort()
