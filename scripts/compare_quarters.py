"""Compare the synchronous, single-part and grouped ledgers on three identical months."""

import argparse
import math
import statistics
from pathlib import Path

from scripts.compare_settlement import BEFORE_BATCH, code_id
from scripts.run_settlement_baseline import BEFORE_MANIFEST, QUARTER, ROOT, run, snapshot


def timings(log: str, orders: int, *, legacy: bool) -> dict[str, float]:
    rows = [
        dict(item.split("=", 1) for item in line.split()[1:])
        for line in log.splitlines()
        if line.startswith("quarter ")
    ]
    totals = [r for r in rows if "distinct_events" in r]
    expected = {
        "distinct_orders": 3 * orders,
        "distinct_events": 6 * orders,
        "net_cents": 3000 * orders,
    }
    if len(totals) != 1 or any(int(totals[0][k]) != n for k, n in expected.items()):
        raise ValueError("Missing independent closing checks")
    phases = ["export_s", "load_s", "delivery_to_close_s"]
    phases += ["sync_s"] if legacy else ["plan_s", "accepted_s", "seal_s", "post_s"]
    costs = {"total_s": float(totals[0]["total_s"]), "verify_s": float(totals[0]["verify_s"])}
    for key in phases:
        samples = [r for r in rows if key in r]
        if [r["month"] for r in samples] != ["7", "8", "9"]:
            raise ValueError(f"Incomplete or repeated {key}")
        if key == "delivery_to_close_s" and any(int(r["events"]) != 2 * orders for r in samples):
            raise ValueError("Unequal monthly workload")
        costs[key] = sum(float(r[key]) for r in samples)
    if (
        any(v < 0 or not math.isfinite(v) for v in costs.values())
        or costs["delivery_to_close_s"] <= 0
    ):
        raise ValueError("Invalid phase time")
    if costs["total_s"] + 0.1 < sum(
        costs[k] for k in ("export_s", "load_s", "delivery_to_close_s", "verify_s")
    ):
        raise ValueError("Inconsistent wall time")
    costs["events_per_s"] = 6 * orders / costs["delivery_to_close_s"]
    return costs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=10003, help="Orders per month")
    args = parser.parse_args()
    n = args.orders
    if not 1001 <= n <= 50000:
        parser.error("Use 1001..50000 orders per month. Use benchmark-quarter for larger runs.")
    results: dict[str, list[float]] = {}
    with snapshot(BEFORE_MANIFEST, QUARTER) as before, snapshot(BEFORE_BATCH, ()) as one:
        for fixture in (
            "tests/stage17/quarter.py",
            "tests/stage17/volume.py",
            "tests/integration/test_delivery_volume.py",
        ):
            if (one / fixture).read_bytes() != (ROOT / fixture).read_bytes():
                raise ValueError("The two declaration-based arms require identical fixtures")
        cases: tuple[tuple[str, Path], ...] = (("sync", before), ("single", one), ("grouped", ROOT))
        ids = [code_id(path) for _, path in cases]
        print(
            f"quarterly orders={3 * n} events={6 * n} sync={BEFORE_MANIFEST} single={BEFORE_BATCH} grouped={ids[-1]}",
            flush=True,
        )
        for i in range(3):
            for label, work in cases[i:] + cases[:i]:
                params = {"ATLAS_TEST_PERIOD_ORDERS": str(n)}
                if label == "sync":
                    params["ATLAS_TEST_REFERENCE_VERSION"] = "16"
                raw = run(work, "quarter_delivery", capture=True, **params)
                values = timings(raw, n, legacy=label == "sync")
                results.setdefault(label, []).append(values["events_per_s"])
                fields = " ".join(f"{key}={value:.4f}" for key, value in values.items())
                print(f"quarterly round={i + 1} mode={label} {fields}", flush=True)
        if ids != [code_id(path) for _, path in cases]:
            raise RuntimeError("Service tree changed during the comparison")
    for label, samples in results.items():
        print(
            f"quarterly mode={label} trials={len(samples)} median_events_per_s={statistics.median(samples):.2f}"
        )


if __name__ == "__main__":
    main()
