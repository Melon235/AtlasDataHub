"""Offer controlled interruptions exclusively to the runner's own disposable test."""

import os
from collections.abc import Callable
from dataclasses import dataclass
from unittest.mock import patch

import pytest


@dataclass
class Outage:
    reboot: Callable[[], None]
    suspend_cache: Callable[[bool], None]


class _Hooks:
    def __init__(self, target: Outage) -> None:
        self.target = target

    @pytest.fixture
    def outage(self) -> Outage:
        return self.target


def run(env: dict[str, str], reboot: Callable[[], None], pause: Callable[[bool], None]) -> int:
    target = _Hooks(Outage(reboot, pause))
    with patch.dict(
        os.environ, {k: v for k, v in env.items() if k.startswith("ATLAS_INTEGRATION_")}
    ):
        return int(
            pytest.main(
                ["-m", "integration", "-q", "-s", "--tb=short", "tests/stage18/recovery_case.py"],
                plugins=[target],
            )
        )
