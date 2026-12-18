"""PostgreSQL transaction and application concurrency tests."""

import pytest

from services.control_plane.database import control_uow
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.stage8.test_access import OWNER, READER, act, approve, race, setup_access, submit_many
from tests.unit.test_repositories_uow import asset, domain

pytestmark = pytest.mark.integration


def test_postgres_receipts_and_compare_and_set(isolated: tuple[str, str]) -> None:
    with control_uow() as tx:
        tx.domains.create(domain())
        tx.data_assets.create(asset())
        tx.commit()
    s = setup_access(control_uow)
    race(s, submit_many(s))
    ref = approve(s)
    act(s, ref, OWNER, 3, "REVOKE")
    assert s.get(READER, ref).state == "REVOKED"
