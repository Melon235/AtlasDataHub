"""Use the operator's promtool binary. Do not require real credentials or a running stack."""

import json
import os
import secrets
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

MONITOR = Path(__file__).resolve().parents[1] / "deploy" / "monitoring"


def dashboard_queries() -> list[str]:
    dashboard = json.loads((MONITOR / "atlas-control.json").read_text())
    return [
        target["expr"].replace("$cluster", "atlas-local")
        for panel in dashboard["panels"]
        for target in panel["targets"]
    ]


def main() -> None:
    def check(*args: str) -> None:
        subprocess.run(
            [os.getenv("PROMTOOL", "promtool"), *args], cwd=MONITOR, check=True, timeout=45
        )

    check("check", "rules", "alerts.yml")
    check("test", "rules", "alerts.test.yml")
    with TemporaryDirectory() as folder:
        root = Path(folder)
        credentials = root / "credentials"
        credentials.write_text(secrets.token_hex(32))
        text = (MONITOR / "prometheus.yml").read_text()
        text = text.replace("/run/secrets/atlas_metrics_token", str(credentials))
        text = text.replace("- alerts.yml", "- " + str(MONITOR / "alerts.yml"))
        (root / "prometheus.yml").write_text(text)
        check("check", "config", str(root / "prometheus.yml"))
        expressions = [
            {"record": f"atlas:dashboard:q{i}", "expr": query}
            for i, query in enumerate(dashboard_queries())
        ]
        (root / "dashboard.yml").write_text(
            json.dumps({"groups": [{"name": "grafana", "rules": expressions}]})
        )
        check("check", "rules", str(root / "dashboard.yml"))


if __name__ == "__main__":
    main()
