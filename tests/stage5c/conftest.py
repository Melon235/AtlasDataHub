import pytest

from services.workbench.accounts import ACCOUNTS


@pytest.fixture(autouse=True)
def local_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ACCOUNTS:
        monkeypatch.setenv(
            "WORKBENCH_PASSWORD_" + name.upper().replace(".", "_"), "fixture-" + name
        )
