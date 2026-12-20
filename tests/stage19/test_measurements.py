"""Check published denominators, cohort order and medians without starting the services."""

import csv
from decimal import Decimal
from pathlib import Path
from statistics import median

BENCHMARKS = Path(__file__).resolve().parents[2] / "docs/benchmarks"


def measurements(name: str) -> tuple[list[dict[str, str]], str]:
    with (BENCHMARKS / f"{name}.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    return rows, (BENCHMARKS / f"{name}.md").read_text(encoding="utf-8")


def test_quarters_use_matching_full_inputs_and_separate_elapsed_times() -> None:
    rows, report = measurements("settlement-quarter")
    assert [int(row["stage"]) for row in rows] == [17, 18, 18, 17, 17, 18]
    for i, row in enumerate(rows):
        assert (int(row["pair"]), int(row["order"])) == (i // 2 + 1, i % 2 + 1)
        assert int(row["orders"]) == 3_000_000 and int(row["events"]) == 6_000_000
        assert int(row["net_cents"]) == 3_000_000_000
        commits = int(row["posting_commits"])
        if row["stage"] == "17":
            assert commits == 30_000
        else:
            assert 7_500 <= commits <= 30_000
        seconds = sum(Decimal(row[k]) for k in ("july_s", "august_s", "september_s"))
        assert seconds == Decimal(row["delivery_s"]) < Decimal(row["total_s"])
        assert Decimal(row["posting_s"]) + Decimal(row["intake_s"]) < seconds
        assert f"{seconds:,.2f}" in report
    for stage in ("17", "18"):
        samples = [r for r in rows if r["stage"] == stage]
        duration = median(Decimal(r["delivery_s"]) for r in samples)
        rate = median(Decimal(r["events"]) / Decimal(r["delivery_s"]) for r in samples)
        headline = report.split("|", 1)[0]
        assert f"{duration:,.2f}" in headline and f"{rate:,.2f}" in headline


def test_journey_comparison_excludes_standalone_examples() -> None:
    rows, report = measurements("finance-journey")
    assert len(rows) == 15
    cases = [int(r["orders"]) for r in rows if r["experiment"] == "single"]
    assert cases == [2, 10_003, 100_003]
    for row in rows:
        n, limit = int(row["orders"]), int(row["worker_max_parts"])
        assert int(row["actors"]) == 13 and int(row["differences"]) == 2
        assert int(row["events"]) == 2 * n and int(row["next_period_cents"]) == 50
        assert int(row["closed_cents"]) == 18_000 + (n - 2) * 1_000
        parts = (n + 199) // 200
        assert int(row["receipts"]) == 2 * parts
        assert 2 * ((parts + limit - 1) // limit) <= int(row["commits"]) <= 2 * parts
        assert 0 < Decimal(row["posting_s"]) < Decimal(row["total_s"])
        assert 0 < Decimal(row["verification_s"])
    for n in (10_003, 100_003):
        group = [r for r in rows if int(r["orders"]) == n and r["experiment"] == "comparison"]
        assert [int(r["trial"]) for r in group] == list(range(1, 7))
        assert [int(r["worker_max_parts"]) for r in group] == [1, 4, 4, 1, 1, 4]
        for key in ("posting_s", "total_s"):
            before, after = (
                median(Decimal(r[key]) for r in group if r["worker_max_parts"] == limit)
                for limit in ("1", "4")
            )
            assert f"{before:,.3f} 秒变为 {after:,.3f} 秒" in report
            assert f"{abs(1 - after / before):.1%}" in report
