"""Stage 15 verifies backwards compatibility for books opened before migration 0012."""

import pytest


@pytest.fixture(autouse=True)
def pre_manifest_books(legacy_books: None) -> None:
    pass
