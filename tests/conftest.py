"""Keep host provider configuration out of the offline verification process."""

import os

import pytest


def pytest_configure(config: pytest.Config) -> None:
    # Clear these before collection imports the default ASGI application.
    # Protocol tests set their own mock transports or loopback endpoints.
    env = pytest.MonkeyPatch()
    config.add_cleanup(env.undo)
    for name in tuple(os.environ):
        if name.startswith(("ATLAS_LLM_", "ATLAS_SQL_")) or name in {
            "DATA_MCP_URL",
            "ATLASRAG_MCP_URL",
            "ATLAS_SHARED_SESSIONS",
            "ATLAS_CONTROL_DB_SLOTS",
        }:
            env.delenv(name)
