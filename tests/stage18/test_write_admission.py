import asyncio

import httpx
import pytest
from fastapi import FastAPI

from services.control_plane.api.admission import Admission, limits

BASE = "/api/v1/finance/books/" + "a" * 64
PART = BASE + "/deliveries/" + "b" * 64 + "/parts/1"


async def test_write_saturation_leaves_a_query_and_an_ordinary_slot() -> None:
    app = FastAPI()
    app.add_middleware(Admission, bounds=(3, 2, 1))
    in_post = asyncio.Event()
    in_query = asyncio.Event()
    unblock = asyncio.Event()

    @app.put(PART)
    @app.post(BASE + "/settlements")
    async def write() -> str:
        in_post.set()
        await unblock.wait()
        return "stored"

    @app.post("/api/v1/assistant/query")
    async def question() -> str:
        in_query.set()
        await unblock.wait()
        return "answer"

    @app.get(PART + "/receipt")
    async def receipt() -> str:
        return "report"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local", follow_redirects=True
    ) as c:
        async with asyncio.timeout(6):
            absent = await c.get(BASE + "/absent")
            assert absent.status_code == 404 and absent.headers["Cache-Control"] == "no-store"
            upload = asyncio.create_task(c.put(PART))
            await in_post.wait()
            for r in (await c.put(PART + "/"), await c.post(BASE + "/settlements")):
                assert r.status_code == 429 and r.headers["Retry-After"] == "1"
                assert r.headers["Cache-Control"] == "no-store"
                assert r.json()["reason_code"] == "SETTLEMENT_CAPACITY"
            query = asyncio.create_task(c.post("/api/v1/assistant/query"))
            await in_query.wait()
            assert (await c.post("/api/v1/assistant/query")).json()[
                "reason_code"
            ] == "QUERY_CAPACITY"
            assert (await c.get(PART + "/receipt")).json() == "report"
            upload.cancel()
            with pytest.raises(asyncio.CancelledError):
                await upload
            unblock.set()
            assert (await query).is_success and (await c.post(BASE + "/settlements")).is_success


def test_write_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ATLAS_HTTP_INFLIGHT", "8")
    assert limits() == (8, 4, 3)
    for malformed in ("0", "8", "unknown"):
        monkeypatch.setenv("ATLAS_SETTLEMENT_INFLIGHT", malformed)
        with pytest.raises(ValueError):
            limits()
