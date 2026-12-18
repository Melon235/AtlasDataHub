"""Measurements for aligned bursts. Only counts and timings leave each API process."""

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from math import ceil
from threading import Lock
from typing import Literal

from services.control_plane.repositories.errors import ConcurrentWriteConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.services.transactions import Factory


class PoolProbe:
    """Count borrowed control-plane connections, excluding waiters."""

    def __init__(self, factory: Factory) -> None:
        self.factory = factory
        self.lock = Lock()
        self.active = 0
        self.peak = 0
        self.conflicts = 0

    @contextmanager
    def uow(self) -> Iterator[ControlPlaneUnitOfWork]:
        with self.factory() as tx:
            with self.lock:
                self.active += 1
                self.peak = max(self.peak, self.active)
            try:
                yield tx
            except ConcurrentWriteConflictError:
                with self.lock:
                    self.conflicts += 1
                raise
            finally:
                with self.lock:
                    self.active -= 1


@dataclass(frozen=True)
class Observation:
    kind: Literal["report", "query"]
    status: int
    ms: int
    correct: bool
    code: str


@dataclass(frozen=True)
class Burst:
    pid: int
    started: float
    ended: float
    observations: tuple[Observation, ...]
    api_connections: int
    mcp_connections: int
    warehouse_reads: int
    model_calls: int
    report_queue_ms: int
    conflicts: int


def nearest_rank(times: list[int], percentile: int) -> int:
    if not times or not 0 < percentile <= 100:
        raise ValueError("Invalid latency samples")
    return sorted(times)[ceil(len(times) * percentile / 100) - 1]


def summarize(parts: list[Burst]) -> str:
    """QPS uses successful requests divided by the whole aligned interval."""
    duration = max(part.ended for part in parts) - min(part.started for part in parts)
    observations = [row for part in parts for row in part.observations]
    result = [f"mix n={len(observations)} wall_ms={round(duration * 1000)}"]
    for kind in ("report", "query"):
        subset = [r for r in observations if r.kind == kind]
        times = [r.ms for r in subset if r.correct]
        result.append(
            f"{kind}={len(times)}/{len(subset)} ok_per_s={len(times) / duration:.2f} 429={sum(r.status == 429 for r in subset)} "
            f"p95_ms={nearest_rank(times, 95) if times else 'NA'} p99_ms={nearest_rank(times, 99) if times else 'NA'}"
        )
    result.append(
        f"api_pool_peak={max(p.api_connections for p in parts)} mcp_pool_peak={max(p.mcp_connections for p in parts)} "
        f"warehouse_reads={sum(p.warehouse_reads for p in parts)} provider_calls={sum(p.model_calls for p in parts)} "
        f"report_queue_total_ms={sum(p.report_queue_ms for p in parts)}"
    )
    failures = Counter((r.status, r.code) for r in observations if not r.correct)
    result.append(
        f"db_retries_or_conflicts={sum(p.conflicts for p in parts)} failed={dict(failures)}"
    )
    return " | ".join(result)
