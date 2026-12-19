"""Reproduce the pre-delivery control plane without changing the current checkout."""

import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BEFORE_MANIFEST = "9a0af96bf882fa6413d3bbe5cf72b53b8aed3212"
QUARTER = (
    "scripts/run_disposable_integration.py",
    "tests/integration/test_report_exports.py",
    "tests/integration/test_delivery_volume.py",
    "tests/stage17/__init__.py",
    "tests/stage17/quarter.py",
    # Both arms use the same preparation for 3M rows. No accounting, API,
    # repository, authorization or migration files are transplanted.
    "services/orchestrator/warehouse_materializer.py",
)


@contextmanager
def snapshot(revision: str, fixtures: Sequence[str]) -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="atlas-baseline-") as directory:
        work = Path(directory)
        with tempfile.TemporaryFile() as stream:
            subprocess.run(
                ["git", "archive", "--format=tar", revision],
                cwd=ROOT,
                check=True,
                stdout=stream,
                timeout=60,
            )
            stream.seek(0)
            with tarfile.open(fileobj=stream) as archive:
                archive.extractall(work, filter="data")
        for relative in fixtures:
            target = work / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / relative, target)
        yield work


def run(work: Path, selector: str, *, capture: bool = False, **params: str) -> str:
    env = {
        key: os.environ[key]
        for key in ("HOME", "PATH", "LANG", "XDG_RUNTIME_DIR")
        if key in os.environ
    }
    env.update(
        UV_OFFLINE="1",
        PYTHONDONTWRITEBYTECODE="1",
        PYTHONUNBUFFERED="1",
        PYTEST_ADDOPTS=f'-k "{selector}" --tb=short -s',
        **params,
    )
    proc = subprocess.run(
        [sys.executable, "-m", "scripts.run_disposable_integration"],
        cwd=work,
        env=env,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.STDOUT if capture else None,
    )
    output = proc.stdout or ""
    if proc.returncode:
        for line in output.splitlines():
            if line.startswith(
                ("FAILED tests/", "ERROR tests/", "tests/integration/", "mixed ", "plan ")
            ):
                print(line[:300], file=sys.stderr)
        proc.check_returncode()
    return output


def main() -> None:
    count = int(os.environ.get("ATLAS_TEST_PERIOD_ORDERS", "1000000"))
    if not 1001 <= count <= 1_000_000:
        raise ValueError("Invalid orders per period")
    print(f"reference control_plane={BEFORE_MANIFEST} shared quarter preparation", flush=True)
    with snapshot(BEFORE_MANIFEST, QUARTER) as work:
        run(
            work,
            "quarter_delivery",
            ATLAS_TEST_PERIOD_ORDERS=str(count),
            ATLAS_TEST_REFERENCE_VERSION="16",
        )


if __name__ == "__main__":
    main()
