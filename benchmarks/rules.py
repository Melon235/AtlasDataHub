"""Record the independent compiler, orchestration and driver-contract gate."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree

from benchmarks.observations import require


def verify_rules(root: Path) -> dict[str, object]:
    with TemporaryDirectory(prefix="atlas-gates-") as tmp:
        result = Path(tmp) / "results.xml"
        run = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "--junitxml",
                str(result),
                "tests/stage5d/test_benchmarks_and_docs.py::test_compiler_denial_reaches_sealed_graph",
                "tests/unit/test_policy_compiler.py",
                "tests/unit/test_data_mcp_concurrency.py::test_pg_read_only_session_stream_row_limit_and_payload_budget",
                "tests/unit/test_data_mcp_concurrency.py::test_driver_errors_are_typed_and_redacted",
                "tests/unit/test_data_mcp_concurrency.py::test_failed_audit_commit_blocks_warehouse",
            ],
            cwd=root,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=120,
            check=False,
        )
        require(run.returncode == 0 and result.exists(), "OFFLINE_RULE_CHECKS")
        cases = ElementTree.parse(result).findall(".//testcase")
        require(
            all(
                case.find("skipped") is None
                and case.find("failure") is None
                and case.find("error") is None
                for case in cases
            ),
            "INCOMPLETE_RULE_GATE",
        )
        denials = sum(
            case.get("name", "").startswith("test_compiler_denial_reaches_sealed_graph[")
            for case in cases
        )
        require(denials == 20, "OFFLINE_DENIAL_COUNT")
        return {
            "status": "PASS",
            "passed_tests": len(cases),
            "terminal_classes": denials,
            "rule_coverage": 20,
            "native_database": "separate integration gate",
        }
