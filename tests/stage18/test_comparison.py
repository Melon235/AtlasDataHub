import json
from collections import Counter
from itertools import pairwise

import pytest

from scripts.compare_quarters import timings
from scripts.compare_settlement import read_result, schedule
from tests.stage18.mixed import failure_sites


def test_diagnostics_for_nested_load_failures_do_not_include_the_payload() -> None:
    leaf = ValueError("private response")
    nested = ExceptionGroup("request body", [TimeoutError("private connection"), leaf])
    failure = ExceptionGroup("internal batch", [nested, AssertionError("private receipt")])
    assert failure_sites(failure) == [
        "outside/TimeoutError",
        "outside/ValueError",
        "outside/AssertionError",
    ]


def test_each_variant_runs_in_each_position_and_follows_every_other_once() -> None:
    runs = schedule("full", 4)
    for idx in range(4):
        assert {run[idx] for run in runs} == {"reference", "book", "single", "tenant"}
    counts = Counter(pair for run in runs for pair in pairwise(run))
    assert len(counts) == 12 and set(counts.values()) == {1}
    assert schedule("pair", 2) == [("reference", "tenant"), ("tenant", "reference")]


def test_cannot_report_a_timed_trial_with_missing_receipts_or_reads() -> None:
    good = {
        "elapsed_s": 6.0,
        "events_per_s": 1003.0,
        "worker_commits": 12,
        "intake_429": 5,
        "seal_429": 0,
        "http_capacity_writes": 0,
        "settlement_capacity": 5,
        **{
            f"{key}_p{q}_ms": q
            for key in ("commit", "intake", "final", "report", "query")
            for q in (50, 95, 99)
        },
        "orders": 3009,
        "events": 6018,
        "verified_events": 6018,
        "parts": 36,
        "intake_202": 36,
        "seal_200": 6,
        "receipts": 36,
        "closing_cents": 3009000,
        "report_offered": 12,
        "report_ok": 10,
        "query_offered": 3,
        "query_ok": 3,
        "query_cache_hits": 1,
        "read_rejected": 2,
        "read_starts_during_backlog": 14,
        "worker_min_parts": 11,
        "worker_max_parts": 25,
        "worker_gate_attempts": 55,
        "worker_gate_denials": 3,
        "read_seconds": 3,
        "read_rate": 5,
    }
    row = "mixed result=" + json.dumps(good)
    assert read_result(row, 1003, 3, 5) == good
    for key in (
        "receipts",
        "closing_cents",
        "report_offered",
        "verified_events",
        "intake_202",
        "read_rejected",
        "worker_max_parts",
        "events_per_s",
        "elapsed_s",
        "settlement_capacity",
    ):
        with pytest.raises(ValueError):
            read_result("mixed result=" + json.dumps(good | {key: good[key] - 1}), 1003, 3, 5)
    with pytest.raises(ValueError):
        read_result("mixed result=" + json.dumps(good | {"final_p99_ms": 80}), 1003, 3, 5)
    with pytest.raises(ValueError):
        read_result(row + "\n" + row, 1003, 3, 5)


def test_quarter_comparison_requires_three_distinct_periods_and_separate_closing_times() -> None:
    lines = [
        "quarter distinct_orders=3009 distinct_events=6018 net_cents=3009000 verify_s=1 total_s=100"
    ]
    for month in (7, 8, 9):
        lines.append(
            f"quarter month={month} events=2006 export_s=3 load_s=2 sync_s=8 delivery_to_close_s=10"
        )
    sample = "\n".join(lines)
    assert timings(sample, 1003, legacy=True)["events_per_s"] == 6018 / 30
    modern = sample.replace("sync_s=8", "plan_s=1 accepted_s=2 seal_s=1 post_s=5")
    assert timings(modern, 1003, legacy=False)["post_s"] == 15
    for bad in (
        "\n".join(lines[:-1]),
        sample.replace("month=9", "month=8"),
        sample.replace("6018", "6017"),
        sample.replace("total_s=100", "total_s=1"),
        sample.replace("sync_s=8", "sync_s=nan"),
    ):
        with pytest.raises(ValueError):
            timings(bad, 1003, legacy=True)
