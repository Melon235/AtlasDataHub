"""Authorization-scoped SQL results and event-loop-local single-flight coordination."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from math import isfinite
from threading import Lock
from time import monotonic
from typing import Generic, Protocol, TypeVar

from services.data_mcp.executor import WarehouseQueryResult, settle
from services.data_mcp.policy_compiler import (
    PolicyCompilationContext,
    compute_canonical_sql_hash,
    compute_policy_digest,
)


def _digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def build_scoped_sql_cache_key(context: PolicyCompilationContext, compiled_sql: str) -> str:
    principal = context.principal.model_dump(mode="json")
    principal["roles"] = sorted(set(principal["roles"]))
    principal["authorized_domains"] = sorted(set(principal["authorized_domains"]))
    domains = sorted(context.effective_domains)
    return ":".join(
        (
            "atlasdh",
            "sql",
            _digest(principal),
            _digest(domains),
            _digest({d: context.domain_epochs[d] for d in domains}),
            compute_policy_digest(context),
            compute_canonical_sql_hash(compiled_sql),
        )
    )


class SqlCacheBackend(Protocol):
    async def get(self, key: str) -> WarehouseQueryResult | None: ...
    async def set(self, key: str, value: WarehouseQueryResult, ttl_seconds: float) -> None: ...
    async def delete(self, key: str) -> None: ...


class InMemorySqlCache:
    def __init__(self, capacity: int = 256, *, clock: Callable[[], float] = monotonic) -> None:
        if capacity < 1:
            raise ValueError("Cache capacity must be positive")
        self._capacity = capacity
        self._clock = clock
        self._lock = Lock()
        self._entries: OrderedDict[str, tuple[float, WarehouseQueryResult]] = OrderedDict()

    async def get(self, key: str) -> WarehouseQueryResult | None:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            expires, value = entry
            if expires <= self._clock():
                del self._entries[key]
                return None
            self._entries.move_to_end(key)
            return value

    async def set(self, key: str, value: WarehouseQueryResult, ttl_seconds: float) -> None:
        if not isfinite(ttl_seconds):
            raise ValueError("Cache TTL must be finite")
        with self._lock:
            if ttl_seconds <= 0:
                self._entries.pop(key, None)
                return
            self._entries[key] = (self._clock() + ttl_seconds, value)
            self._entries.move_to_end(key)
            if len(self._entries) > self._capacity:
                self._entries.popitem(last=False)

    async def delete(self, key: str) -> None:
        with self._lock:
            self._entries.pop(key, None)


T = TypeVar("T")


@dataclass
class _Flight(Generic[T]):
    task: asyncio.Task[T]
    waiters: int = 0


class ScopedSingleFlight(Generic[T]):
    """One instance per engine/event loop. Slot mutations contain no await points."""

    def __init__(self) -> None:
        self._flights: dict[str, _Flight[T]] = {}

    @property
    def active_count(self) -> int:
        return len(self._flights)

    async def run(self, key: str, operation: Callable[[], Awaitable[T]]) -> T:
        async def lead() -> T:
            return await operation()

        flight = self._flights.get(key)
        if flight is None:
            flight = _Flight(asyncio.create_task(lead()))
            self._flights[key] = flight
        flight.waiters += 1
        try:
            return await asyncio.shield(flight.task)
        finally:
            flight.waiters -= 1
            if not flight.waiters:
                del self._flights[key]
                if not flight.task.done():
                    flight.task.cancel()
                await settle(flight.task)
