"""Staff-only export requests, progress, cancellation, and private ranged CSV responses."""

from collections.abc import Callable
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import StreamingResponse

from services.control_plane.api.business import IdempotencyKey, staff_router
from services.control_plane.api.reports import Version
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.exports import ExportView, RequestExport
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.export_download import DownloadService, RangeError
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.exports import ExportService
from services.control_plane.services.transactions import Factory


def export_router(
    sessions: SharedSessions, factory: Factory, cipher: Callable[[], ExportCipher]
) -> APIRouter:
    api = staff_router(sessions.require)
    Caller = Annotated[Principal, Depends(sessions.require)]
    service = ExportService(factory, cipher)
    downloads = DownloadService(factory, cipher)

    @api.post("/reports/{ref}/versions/{version}/exports", status_code=202)
    def request_export(
        p: Caller, ref: BusinessID, version: Version, key: IdempotencyKey, body: RequestExport
    ) -> CommandResult:
        return service.request(p, ref, version, key, body)

    @api.get("/exports/{ref}")
    def progress(p: Caller, ref: BusinessID) -> ExportView:
        return service.get(p, ref)

    @api.post("/exports/{ref}/cancel")
    def cancel(p: Caller, ref: BusinessID, key: IdempotencyKey) -> CommandResult:
        return service.cancel(p, ref, key)

    @api.get("/exports/{ref}/file")
    @api.head("/exports/{ref}/file")
    def download(p: Caller, ref: BusinessID, request: Request) -> Response:
        auth = request.headers.get("authorization")

        def verify(tx: ControlPlaneUnitOfWork) -> None:
            sessions.verify_for_dispatch(tx, auth, p)

        ranges = request.headers.getlist("range")
        value = ",".join(ranges) if ranges else None
        try:
            plan = downloads.prepare(
                p, ref, verify, requested=value, if_range=request.headers.get("if-range")
            )
        except RangeError as exc:
            return Response(
                status_code=416,
                headers={"Content-Range": f"bytes */{exc.total}", "Accept-Ranges": "bytes"},
            )
        headers = {
            "Accept-Ranges": "bytes",
            "Content-Length": str(plan.end - plan.start + 1),
            "Content-Disposition": f'attachment; filename="orders-{ref[:16]}.csv"',
            "X-Content-Type-Options": "nosniff",
            "ETag": '"' + plan.sha256 + '"',
            "X-File-SHA256": plan.sha256,
        }
        if plan.partial:
            headers["Content-Range"] = f"bytes {plan.start}-{plan.end}/{plan.total}"
        code = 206 if plan.partial else 200
        if request.method == "HEAD":
            return Response(status_code=code, headers=headers, media_type="text/csv")
        return StreamingResponse(
            downloads.stream(p, plan, verify),
            status_code=code,
            headers=headers,
            media_type="text/csv",
        )

    return api
