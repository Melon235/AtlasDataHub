"""Use the deployed role for the recovery drill; no privileged fallback."""

import os
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from sqlalchemy.engine import make_url


@pytest.fixture
def settlement_dsn(isolated: tuple[str, str]) -> str:
    base = os.environ.get("ATLAS_INTEGRATION_SETTLEMENT_DSN")
    if not base:
        pytest.skip("Dedicated worker login missing. Run make test-disposable.")
    with psycopg.connect(isolated[0]) as owner:
        assert owner.execute("SELECT current_schema()").fetchone() == (isolated[1],)
        owner.execute(sql.SQL(Path("deploy/settlement-worker-grants.sql").read_text()))
    url = make_url(base).update_query_dict({"options": f"-csearch_path={isolated[1]},public"})
    scoped = url.render_as_string(hide_password=False)
    with psycopg.connect(scoped) as worker:
        assert worker.execute("""
            SELECT current_user, current_schema(), has_database_privilege('warehouse','CONNECT'),
               has_table_privilege('account_sessions','SELECT'),has_table_privilege('export_parts','SELECT'),
               has_table_privilege('finance_closings','INSERT'),has_table_privilege('finance_delivery_parts','INSERT'),
               has_table_privilege('finance_postings','UPDATE'),has_table_privilege('audit_traces','UPDATE')
        """).fetchone() == (
            "atlas_settlement_worker",
            isolated[1],
            False,
            False,
            False,
            False,
            False,
            False,
            False,
        )
    return scoped
