"""Rotate identical HTTP traffic across the archived and optimized control planes."""

import argparse
import hashlib
import json
import math
import statistics
import sys
from pathlib import Path

from scripts.run_settlement_baseline import ROOT, run, snapshot

BEFORE_BATCH = "e64357d0c35733b5891cf90ed3f316014085ca00"
HARNESS = (
    "tests/stage18/__init__.py",
    "tests/stage18/processes.py",
    "tests/stage18/mixed.py",
    "tests/integration/test_mixed_settlement.py",
    "tests/integration/test_posting_plan.py",
)

SUITES = {
    "full": ("reference", "single", "book", "tenant"),
    "pair": ("reference", "tenant"),
    "routing": ("book", "tenant"),
    "group": ("single", "tenant"),
}
Measure = dict[str, int | float]


def code_id(root: Path) -> str:
    """Identify the measured Python service tree even before its stage commit."""
    digest = hashlib.sha256()
    for file in sorted((root / "services").rglob("*.py")):
        digest.update(file.relative_to(root).as_posix().encode() + b"\x00")
        digest.update(hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def schedule(suite: str, rounds: int) -> list[tuple[str, ...]]:
    modes = SUITES[suite]
    # For four arms, balance both running position and preceding configuration.
    positions: tuple[int, ...]
    if len(modes) == 4:
        positions = (0, 1, 3, 2)
    else:
        positions = tuple(range(len(modes)))
    return [tuple(modes[(i + j) % len(modes)] for j in positions) for i in range(rounds)]


def read_result(log: str, orders: int, seconds: int, rate: int) -> Measure:
    chunks = [
        line.removeprefix("mixed result=")
        for line in log.splitlines()
        if line.startswith("mixed result=")
    ]
    if len(chunks) != 1:
        raise ValueError("Exactly one completed trial required")
    result: Measure = json.loads(chunks[0])
    expected_parts = 6 * ((orders + 199) // 200)
    if (
        not isinstance(result, dict)
        or any(
            type(n) not in (int, float) or not math.isfinite(n) or n < 0 for n in result.values()
        )
        # Elapsed seconds have three decimals, event rate has two.
        or result["elapsed_s"] <= 0
        or abs(result["events_per_s"] * result["elapsed_s"] - 6 * orders)
        > 0.00051 * result["events_per_s"] + 0.0051 * result["elapsed_s"]
        or result["orders"] != 3 * orders
        or result["events"] != 6 * orders
        or result["verified_events"] != 6 * orders
        or result["parts"] != expected_parts
        or result["receipts"] != expected_parts
        or result["intake_202"] != expected_parts
        or result["seal_200"] != 6
        or result["closing_cents"] != 3000 * orders
        or result["report_offered"] + result["query_offered"] != seconds * rate
        or result["report_offered"] < result["report_ok"]
        or result["query_offered"] < result["query_ok"]
        or result["query_offered"] != (seconds * rate + 4) // 5
        or result["query_cache_hits"] > result["query_ok"]
        or result["report_ok"] + result["query_ok"] + result["read_rejected"] != seconds * rate
        or result["read_starts_during_backlog"] > seconds * rate
        or result["worker_min_parts"] + result["worker_max_parts"] != expected_parts
        or result["worker_gate_denials"] > result["worker_gate_attempts"]
        or not math.ceil(expected_parts / 4) <= result["worker_commits"] <= expected_parts
        or result["intake_429"] + result["seal_429"]
        != result["http_capacity_writes"] + result["settlement_capacity"]
        or any(
            not result[key + "_p50_ms"] <= result[key + "_p95_ms"] <= result[key + "_p99_ms"]
            for key in ("commit", "intake", "final", "report", "query")
        )
        or result["read_seconds"] != seconds
        or result["read_rate"] != rate
    ):
        raise ValueError("Invalid settlement trial")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=tuple(SUITES), default="full")
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--orders", type=int, default=20000, help="Orders per month")
    parser.add_argument("--senders", type=int, default=6)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--rate", type=int, default=15)
    parser.add_argument("--output", type=Path, help="Optional new aggregate JSON file")
    parser.add_argument(
        "--plans",
        action="store_true",
        help="Inspect a control-plane posting plan for each service tree",
    )
    args = parser.parse_args()
    if not (
        1 <= args.rounds <= 8
        and 1001 <= args.orders <= 50000
        and 2 <= args.senders <= 32
        and 3 <= args.seconds <= 300
        and 5 <= args.rate <= 60
    ):
        parser.error("Invalid load bounds")
    if args.output and args.output.exists():
        parser.error("Select a new output file")
    settings = {
        "ATLAS_TEST_PERIOD_ORDERS": str(args.orders),
        "ATLAS_TEST_SENDERS": str(args.senders),
        "ATLAS_TEST_MIXED_SECONDS": str(args.seconds),
        "ATLAS_TEST_MIXED_RATE": str(args.rate),
    }
    order = schedule(args.suite, args.rounds)
    results: dict[str, list[Measure]] = {mode: [] for mode in order[0]}
    with snapshot(BEFORE_BATCH, HARNESS) as base:
        for fixture in ("tests/stage17/volume.py", "tests/stage17/quarter.py"):
            if (base / fixture).read_bytes() != (ROOT / fixture).read_bytes():
                raise ValueError("Quarterly fixture changed between arms")
        ids = {"reference": code_id(base), "candidate": code_id(ROOT)}
        print("comparison service_trees=" + json.dumps(ids), flush=True)
        if args.plans:
            for label, path in (("reference", base), ("candidate", ROOT)):
                output = run(path, "settlement_plan", capture=True, **settings)
                for line in output.splitlines():
                    if line.startswith("plan "):
                        print(f"{label} {line}", flush=True)
        for i, cycle in enumerate(order, 1):
            for mode in cycle:
                work = base if mode == "reference" else ROOT
                print(f"comparison round={i} start={mode}", flush=True)
                raw = run(
                    work, "mixed_settlement", capture=True, ATLAS_TEST_POSTING_MODE=mode, **settings
                )
                metrics = read_result(raw, args.orders, args.seconds, args.rate)
                if metrics["senders"] != args.senders:
                    raise ValueError("Wrong number of senders")
                results[mode].append(metrics)
                print(
                    f"comparison round={i} mode={mode} metrics="
                    + json.dumps(metrics, sort_keys=True, separators=(",", ":")),
                    flush=True,
                )
        if code_id(ROOT) != ids["candidate"]:
            raise RuntimeError("Service code changed while measuring")
    for mode, entries in results.items():
        rates = [x["events_per_s"] for x in entries]
        print(
            f"comparison mode={mode} n={len(entries)} median_events_per_s={statistics.median(rates):.2f}"
        )
    if args.output:
        payload = {
            "baseline_commit": BEFORE_BATCH,
            "service_trees": ids,
            "python": sys.version.split()[0],
            "workload": {
                "orders_per_month": args.orders,
                "senders": args.senders,
                "reads_per_second": args.rate,
                "seconds": args.seconds,
                "api_processes": 2,
                "consumers": 2,
            },
            "order": order,
            "results": results,
        }
        with args.output.open("x", encoding="utf-8") as fp:
            json.dump(payload, fp, indent=2, sort_keys=True, allow_nan=False)
            fp.write("\n")


if __name__ == "__main__":
    main()
