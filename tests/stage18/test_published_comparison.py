"""Check the published per-run aggregates with the benchmark's own invariants."""

import csv
import json
from pathlib import Path

from scripts.compare_settlement import read_result, schedule


def test_mixed_sample_has_complete_balanced_runs_and_reconciled_outcomes() -> None:
    path = Path(__file__).resolve().parents[2] / "docs/benchmarks/settlement-mixed.csv"
    with path.open(encoding="utf-8", newline="") as f:
        records = list(csv.DictReader(f))
    expected = [
        (senders, number, pos, mode)
        for senders, suite in ((6, "full"), (32, "pair"))
        for number, cycle in enumerate(schedule(suite, 4), 1)
        for pos, mode in enumerate(cycle, 1)
    ]
    assert len(records) == len(expected)
    for row, spec in zip(records, expected, strict=True):
        assert (
            int(row["senders"]),
            int(row.pop("round")),
            int(row.pop("position")),
            row.pop("mode"),
        ) == spec
        # Numeric trial fields only. Recheck denominators, accounting and latencies.
        fields = {k: json.loads(v) for k, v in row.items()}
        verified = read_result(
            "mixed result=" + json.dumps(fields), orders=20_000, seconds=30, rate=15
        )
        assert verified["worker_commits"] <= verified["receipts"]
        if spec[3] in {"reference", "single"}:
            assert verified["worker_commits"] == verified["receipts"]
        assert verified["peak_received_pending"] <= verified["parts"]
        assert (
            verified["worker_deadlocks"] + verified["worker_serialization"]
            <= verified["worker_checkouts"]
        )
