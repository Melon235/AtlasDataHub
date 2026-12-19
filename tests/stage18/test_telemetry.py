from unittest.mock import patch

from services.control_plane.observability import queue_export
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.services.delivery_work import DeliveryWorker
from tests.stage13.support import exports
from tests.stage15.support import ERP, MAKER, batch, mirrored, open_book
from tests.stage16.signals import values
from tests.stage17.support import ISSUER, SEAL, declaration, intake


def test_delivery_telemetry_is_aggregate_and_reports_stalled_work() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        packet = batch(*mirrored(3))
        plan = declaration(svc.get(MAKER, ref).book, [packet, packet])
        uid = api.declare(ISSUER, ref, "recon-telemetry", plan).entity_id

        def snapshot(state: str, count: int) -> None:
            text = queue_export(case.factory).decode()
            assert all(
                key not in text for key in (ref, uid, plan.reference, plan.digest, ERP.principal_id)
            )
            assert values(text, "atlas_queue_snapshot_up") == [1]
            assert values(text, "atlas_settlement_declarations", state=state) == [1]
            assert sum(values(text, "atlas_settlement_declarations")) == 1
            assert values(text, "atlas_settlement_pending_parts", state=state) == [count]
            assert values(text, "atlas_settlement_oldest_seconds", state=state)[0] >= 0

        snapshot("RECEIVING", 2)
        for n in (2, 1):
            api.accept(ERP, ref, uid, n, f"recon-part-{n}", packet)
        snapshot("RECEIVING", 2)
        api.seal(ISSUER, ref, uid, "telemetry-seal", SEAL)
        snapshot("READY", 2)
        worker = DeliveryWorker(case.factory, max_parts=1)
        assert worker.tick()
        snapshot("READY", 1)
        assert worker.tick()
        snapshot("BLOCKED", 1)
        with patch.object(MemoryRecords, "delivery_health", side_effect=PersistenceError):
            raw = queue_export(case.factory).decode()
            assert values(raw, "atlas_queue_snapshot_up") == [0]
            assert "atlas_settlement_" not in raw and "atlas_queue_items" not in raw
