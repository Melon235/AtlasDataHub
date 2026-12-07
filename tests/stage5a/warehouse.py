"""Observe the actual permitted SQL at the warehouse boundary in both transports."""

from services.control_plane.schemas.contracts import CompiledSqlDecision
from services.control_plane.seed import DemoWarehouseDataset
from services.data_mcp.executor import CancelHandle, WarehouseQueryResult


class ObservedWarehouse(DemoWarehouseDataset):
    def __init__(self) -> None:
        self.compiled: list[str] = []

    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        assert decision.compiled_sql is not None
        self.compiled.append(decision.compiled_sql)
        return await super().execute(
            decision=decision, max_payload_bytes=max_payload_bytes, cancel_handle=cancel_handle
        )
