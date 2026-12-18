from services.control_plane.schemas.exports import ExportPart
from services.control_plane.services.jobs import JobService
from tests.stage13.support import FINANCE, exports


def test_pages_release_the_lease_between_checkpoints_and_reconcile_before_activation() -> None:
    with exports() as case:
        ref = case.submit()
        service = case.service
        view = service.get(FINANCE, ref)
        assert view.state == "QUEUED" and view.total_rows == 2003
        regular = JobService(case.factory)
        assert regular.tick() and not regular.tick()
        assert case.row(ref).state == "QUEUED"
        for ordinal, expected in enumerate((1000, 2000, 2003), 1):
            assert case.tick()
            row = case.row(ref)
            assert row.state == ("WRITING" if ordinal < 3 else "VERIFYING")
            assert (
                row.rows_written == expected
                and row.parts == ordinal
                and row.last_order_id == expected * 3
            )
            assert row.gross_cents == expected * 1200 and row.refund_cents == expected * 200
            with case.factory() as tx:
                assert len(tx.records.page(ExportPart, {"export_id": ref})) == ordinal
            assert not regular.inbox(FINANCE, "sales")
        assert case.tick()
        row = case.row(ref)
        assert row.state == "READY" and row.sha256 and case.orders.reads == 5
        assert not case.tick()
        (notice,) = regular.inbox(FINANCE, "sales")
        assert notice.kind == "REPORT_EXPORT" and notice.subject == ref
