"""Gate contention yields its UoW, separate from the rate and dispatch queues."""

from collections.abc import Iterator
from contextlib import contextmanager
from unittest.mock import patch

import pytest

from benchmarks.business_load import Burst, Observation, nearest_rank, summarize
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.services.quota import QuotaDenied, QuotaService
from tests.stage8.test_access import READER
from tests.stage11.test_quota import reserve, service


def test_retry_closes_snapshot_before_sleeping() -> None:
    configured = service()
    active = 0
    opened = 0

    @contextmanager
    def counted() -> Iterator[ControlPlaneUnitOfWork]:
        nonlocal active, opened
        with configured.factory() as tx:
            active += 1
            opened += 1
            try:
                yield tx
            finally:
                active -= 1

    s = QuotaService(counted)

    def outside(_: float) -> None:
        assert active == 0

    with (
        patch.object(MemoryRecords, "try_gate", side_effect=[False, False, True]),
        patch("services.control_plane.services.quota.time.sleep", side_effect=outside) as wait,
    ):
        row = reserve(s)
    assert opened == 3 and wait.call_count == 2 and not active
    assert len(s.history(READER)) == 1 and s.usage(READER).user_held == row.planned


def test_gate_wait_is_bounded_and_does_not_debit_on_timeout() -> None:
    s = service()
    with (
        patch.object(MemoryRecords, "try_gate", return_value=False),
        patch("services.control_plane.services.quota.time") as clock,
    ):
        clock.monotonic.side_effect = [0, 3.1]
        with pytest.raises(QuotaDenied, match="BUSY"):
            reserve(s)
    assert not s.history(READER) and not s.usage(READER).department_held


def test_mix_throughput_denominator_and_tail_include_only_valid_results() -> None:
    rows = (
        Observation("report", 200, 10, True, ""),
        Observation("query", 429, 100, False, "AI_BUSY"),
        Observation("query", 200, 19, True, ""),
    )
    text = summarize([Burst(1, 1.0, 3.0, rows, 1, 2, 1, 1, 1, 0)])
    assert "query=1/2 ok_per_s=0.50 429=1 p95_ms=19 p99_ms=19" in text
    assert "AI_BUSY" in text
    assert nearest_rank(list(range(100, 0, -1)), 95) == 95
    with pytest.raises(ValueError):
        nearest_rank([], 99)
