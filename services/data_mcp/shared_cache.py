"""Redis-backed, identity-bound cache. A lease coordinates misses, never authorizes reads."""

import asyncio
import hashlib
import os
import random
import re
import secrets
import time
from collections.abc import Awaitable, Callable
from typing import Protocol
from urllib.parse import urlsplit

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from redis.asyncio import Redis
from redis.exceptions import RedisError

from services.data_mcp.cache import InMemorySqlCache
from services.data_mcp.executor import (
    BackpressureRejectedError,
    WarehouseExecutionError,
    WarehouseQueryResult,
)

_RELEASE = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""
_PUBLISH = """
if redis.call('get', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('psetex', KEYS[2], ARGV[2], ARGV[3])
redis.call('del', KEYS[1])
return 1
"""


class CacheUnavailable(WarehouseExecutionError):
    reason_code = "SHARED_CACHE_UNAVAILABLE"


class RedisPort(Protocol):
    async def command(self, *args: str | int | bytes) -> object: ...
    async def aclose(self) -> None: ...


class RedisConnection:
    def __init__(self, url: str) -> None:
        parsed = urlsplit(url)
        if (
            parsed.scheme not in ("redis", "rediss")
            or not parsed.hostname
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Invalid SQL cache endpoint")
        self.client = Redis.from_url(
            url,
            socket_timeout=1.0,
            socket_connect_timeout=1.0,
            max_connections=64,
            decode_responses=False,
        )

    async def command(self, *args: str | int | bytes) -> object:
        execute: Callable[..., Awaitable[object]] = self.client.execute_command
        return await execute(*args)

    async def aclose(self) -> None:
        await self.client.aclose()


class RedisSqlCache:
    """Share encrypted results across replicas, with a short, bounded local L1."""

    def __init__(
        self,
        redis: RedisPort,
        key: bytes,
        namespace: str,
        *,
        wait_seconds: float = 6.0,
        lease_ms: int = 9000,
        local_seconds: float = 1.0,
    ) -> None:
        if (
            len(key) != 32
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", namespace)
            or not 0 < wait_seconds <= 30
            or not 1 <= lease_ms <= 60000
            or not 0 <= local_seconds <= 30
        ):
            raise ValueError("Invalid shared SQL cache configuration")
        self.redis = redis
        self._cipher = AESGCM(key)
        self._prefix = "atlasdh:sql:v1:" + namespace + ":"
        self._local = InMemorySqlCache()
        self._wait_seconds = wait_seconds
        self._lease_ms = lease_ms
        self._local_seconds = local_seconds

    @classmethod
    def from_env(cls) -> "RedisSqlCache | None":
        url = os.getenv("ATLAS_SQL_CACHE_REDIS_URL", "")
        secret = os.getenv("ATLAS_SQL_CACHE_KEY", "")
        namespace = os.getenv("ATLAS_SQL_CACHE_NAMESPACE", "")
        if not url and not secret and not namespace:
            return None
        if (
            not re.fullmatch(r"[0-9a-fA-F]{64}", secret)
            or secret == os.getenv("ATLAS_JWT_SECRET")
            or not url
        ):
            raise ValueError(
                "A separate 32-byte hexadecimal SQL cache key and endpoint are required"
            )
        return cls(RedisConnection(url), bytes.fromhex(secret), namespace)

    def _key(self, key: str) -> str:
        return self._prefix + "{" + hashlib.sha256(key.encode()).hexdigest() + "}"

    async def _command(self, *args: str | int | bytes) -> object:
        try:
            async with asyncio.timeout(1.5):
                return await self.redis.command(*args)
        except (RedisError, OSError, TimeoutError):
            raise CacheUnavailable from None

    def _encode(
        self, name: str, value: WarehouseQueryResult, ttl_seconds: float
    ) -> tuple[bytes, int]:
        ttl = max(1, int(ttl_seconds * random.uniform(900, 1000)))
        nonce = secrets.token_bytes(12)
        expires = (int(time.time() * 1000) + ttl).to_bytes(8, "big")
        data = expires + value.model_dump_json().encode()
        return nonce + self._cipher.encrypt(nonce, data, name.encode()), ttl

    async def get(self, key: str) -> WarehouseQueryResult | None:
        value = await self._local.get(key)
        if value is not None:
            return value
        name = self._key(key)
        raw = await self._command("GET", name)
        if raw is None:
            return None
        if not isinstance(raw, bytes) or not 36 < len(raw) <= 4 * 1024 * 1024:
            raise CacheUnavailable
        try:
            data = self._cipher.decrypt(raw[:12], raw[12:], name.encode())
            remaining = int.from_bytes(data[:8], "big") / 1000 - time.time()
            if remaining <= 0:
                return None
            result = WarehouseQueryResult.model_validate_json(data[8:])
        except (InvalidTag, ValueError):
            raise CacheUnavailable from None
        await self._local.set(key, result, min(remaining, self._local_seconds))
        return result

    async def delete(self, key: str) -> None:
        await self._local.delete(key)
        await self._command("DEL", self._key(key))

    async def fill(
        self, key: str, ttl_seconds: float, operation: Callable[[], Awaitable[WarehouseQueryResult]]
    ) -> tuple[WarehouseQueryResult, bool]:
        """Return (result, hit). Only the current owner may atomically publish or release."""
        name = self._key(key)
        lock = name + ":lease"
        token = secrets.token_bytes(24)
        deadline = time.monotonic() + self._wait_seconds
        while True:
            if time.monotonic() >= deadline:
                raise BackpressureRejectedError
            granted = await self._command("SET", lock, token, "NX", "PX", self._lease_ms)
            if granted is True:
                break
            if granted is not None:
                raise CacheUnavailable
            await asyncio.sleep(random.uniform(0.015, 0.045))
            existing = await self.get(key)
            if existing is not None:
                return existing, True
        published = False
        try:
            existing = await self.get(key)
            if existing is not None:
                return existing, True
            value = await operation()
            payload, ttl = self._encode(name, value, ttl_seconds)
            if await self._command("EVAL", _PUBLISH, 2, lock, name, token, ttl, payload) != 1:
                raise CacheUnavailable
            published = True
            return value, False
        finally:
            if not published:
                await self._command("EVAL", _RELEASE, 1, lock, token)

    async def aclose(self) -> None:
        await self.redis.aclose()
