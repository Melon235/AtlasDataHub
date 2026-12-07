"""Explicit configuration and typed host interfaces for the local workbench."""

from typing import Protocol

from pydantic import Field

from services.control_plane.schemas.contracts import FrozenContractModel, Principal
from services.control_plane.services.shadow_swap_service import ShadowSwapRequest
from services.orchestrator.masking import StagingQualityReport


class WorkbenchConfig(FrozenContractModel):
    control_port: int = Field(default=8100, ge=1, le=65535)
    data_port: int = Field(default=8101, ge=1, le=65535)
    rag_port: int = Field(default=8102, ge=1, le=65535)
    dagster_port: int | None = Field(default=3000, ge=1, le=65535)


class PreparedBatch(FrozenContractModel):
    report: StagingQualityReport
    swap_request: ShadowSwapRequest


class WorkbenchStagingController(Protocol):
    def prepare_staging_batch(
        self, domain_id: str, *, verified: bool, principal: Principal
    ) -> PreparedBatch: ...
