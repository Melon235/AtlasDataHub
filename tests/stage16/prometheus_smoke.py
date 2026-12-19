"""Optional end-to-end scrape in a temporary Prometheus, using a synthetic monthly report."""

import os
import secrets
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
import pytest

from scripts.check_monitoring import MONITOR, dashboard_queries
from services.control_plane.main import create_control_plane_app
from tests.stage5a.test_dual_repo_real_http_e2e import port, serve
from tests.stage10.fixtures import EMPLOYEE, scenario
from tests.stage12.support import issue
from tests.unit.test_data_mcp_tools_e2e import AUTH


@pytest.mark.integration
def test_real_scrape_and_dashboard_expressions(monkeypatch: pytest.MonkeyPatch) -> None:
    token = secrets.token_hex(32)
    monkeypatch.setenv("ATLAS_METRICS_TOKEN", token)
    with TemporaryDirectory() as folder, scenario() as case:
        root = Path(folder)
        ref = case.publish()
        user = issue(case.service.factory, EMPLOYEE)
        api = create_control_plane_app(
            AUTH, case.service.factory, report_service=case.service, shared_sessions=True
        )
        with serve(api) as url, httpx.Client(trust_env=False, timeout=4) as client:
            credentials = root / "credentials"
            credentials.write_text(token)
            config = (MONITOR / "prometheus.yml").read_text()
            config = config.replace("/run/secrets/atlas_metrics_token", str(credentials))
            config = config.replace("- alerts.yml", "- " + str(MONITOR / "alerts.yml"))
            config = config.replace("control-plane:8100", url.removeprefix("http://"))
            config = config.replace(": 15s", ": 1s").replace(": 5s", ": 1s")
            path = root / "prometheus.yml"
            path.write_text(config)
            target = f"127.0.0.1:{port()}"
            query = f"http://{target}/api/v1/query"
            with subprocess.Popen(
                [
                    os.environ.get("PROMETHEUS", "prometheus"),
                    "--config.file=" + str(path),
                    "--storage.tsdb.path=" + str(root / "db"),
                    "--web.listen-address=" + target,
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ) as server:
                try:
                    for _ in range(50):
                        time.sleep(0.4)
                        assert server.poll() is None
                        report = client.get(
                            url + "/api/v1/reports/" + ref, headers={"Authorization": user}
                        )
                        assert report.status_code == 200
                        try:
                            check = client.get(
                                query,
                                params={
                                    "query": 'sum(increase(atlas_http_requests_total{status="2xx"}[1m])) > 0'
                                },
                            )
                        except httpx.ConnectError:
                            continue
                        if check.is_success and check.json()["data"]["result"]:
                            break
                    else:
                        pytest.fail("Prometheus did not observe two successful report scrapes")
                    health = client.get(query, params={"query": "atlas_queue_snapshot_up"})
                    assert health.json()["data"]["result"][0]["value"][1] == "1"
                    expressions = dashboard_queries()
                    assert expressions
                    for expr in expressions:
                        result = client.get(query, params={"query": expr})
                        assert result.is_success and result.json()["status"] == "success"
                        if "atlas_queue_items" in expr and "outbox" in expr:
                            observed = {
                                (row["metric"]["lane"], row["metric"]["state"])
                                for row in result.json()["data"]["result"]
                            }
                            expected = {
                                (lane, state)
                                for lane in ("critical", "notifications", "exports")
                                for state in ("outbox", "ready", "retry")
                            }
                            assert observed == expected | {
                                ("notifications", "fanout"),
                                ("notifications", "timer"),
                                ("exports", "purge"),
                            }
                        if "atlas_http_duration_seconds_bucket" in expr:
                            rows = result.json()["data"]["result"]
                            assert any(
                                row["metric"].get("route") == "/api/v1/reports/{ref}"
                                and float(row["value"][1]) > 0
                                for row in rows
                            )
                    metrics = client.get(
                        url + "/internal/metrics", headers={"Authorization": "Bearer " + token}
                    )
                    assert metrics.status_code == 200
                    subprocess.run(
                        [os.environ.get("PROMTOOL", "promtool"), "check", "metrics"],
                        input=metrics.content,
                        check=True,
                        timeout=15,
                    )
                finally:
                    if server.poll() is None:
                        server.terminate()
                        try:
                            server.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            server.kill()
                            raise
