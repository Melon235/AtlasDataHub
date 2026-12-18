"""Keep connection parameters out of native test reports and CI artifacts."""

from collections.abc import Generator
from pathlib import Path

import pytest


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    report = yield
    # Fixture arguments and captured driver messages can both contain complete DSNs.
    report.sections.clear()
    if report.failed and call.excinfo is not None:
        path, start_line, _ = item.location
        for frame in reversed(call.excinfo.traceback):
            if Path(frame.path).parent == Path(__file__).parent:
                path = str(Path("tests/integration") / Path(frame.path).name)
                start_line = frame.lineno
                break
        frames = [
            f"{Path(f.path).name} line {f.lineno + 1}"
            for f in call.excinfo.traceback
            if "services" in Path(f.path).parts
        ]
        origin = f" ({', '.join(frames[-4:])})" if frames else ""
        report.longrepr = (
            f"{path}:{(start_line or 0) + 1}: {report.when}: {call.excinfo.typename}{origin}"
        )
    return report
