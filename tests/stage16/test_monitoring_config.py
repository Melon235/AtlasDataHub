"""Offline dashboard checks. The separate promtool gate executes the actual rules."""

import json
import re

from scripts.check_monitoring import MONITOR, dashboard_queries


def test_dashboard_panels_are_disjoint_and_queue_samples_are_not_added_per_replica() -> None:
    board = json.loads((MONITOR / "atlas-control.json").read_text())
    occupied: set[tuple[int, int]] = set()
    assert len({p["id"] for p in board["panels"]}) == len(board["panels"])
    for panel in board["panels"]:
        assert panel["datasource"]["uid"] == "${source}"
        pos = panel["gridPos"]
        assert 0 <= pos["x"] < pos["x"] + pos["w"] <= 24
        cells = {
            (x, y)
            for x in range(pos["x"], pos["x"] + pos["w"])
            for y in range(pos["y"], pos["y"] + pos["h"])
        }
        assert cells and not occupied.intersection(cells)
        occupied.update(cells)
        for target in panel["targets"]:
            expr = target["expr"]
            assert "$cluster" in expr and 'job="atlas-control"' in expr
            if any(
                name in expr
                for name in (
                    "atlas_queue_items",
                    "atlas_queue_oldest_seconds",
                    "atlas_job_lease_recoveries",
                )
            ):
                assert expr.startswith("max by (lane")
    queries = "\n".join(dashboard_queries())
    assert "atlas_query_responses_total" in queries and "atlas_http_requests_total" in queries
    assert "$cluster" not in queries and "atlas-local" in queries


def test_alerts_have_examples_and_scraper_uses_a_separate_credential_file() -> None:
    rules = (MONITOR / "alerts.yml").read_text()
    tests = (MONITOR / "alerts.test.yml").read_text()
    names = re.findall(r"- alert: (\w+)", rules)
    assert names and len(set(names)) == len(names)
    assert set(names) == set(re.findall(r"alertname: (\w+)", tests))
    config = (MONITOR / "prometheus.yml").read_text()
    assert "credentials_file: /run/secrets/atlas_metrics_token" in config
    assert "credentials:" not in config
    assert "metrics_path: /internal/metrics" in config
