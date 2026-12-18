"""Run-scoped writer services. Production connections are opened only by executing steps."""

import os
import secrets
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from dagster import InitResourceContext, resource

from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    ClearanceLevel,
    DomainSpec,
    Principal,
    PrincipalType,
)
from services.control_plane.services.knowledge_sync_service import (
    AtlasRagSyncRunner,
    KnowledgeSyncService,
)
from services.control_plane.services.shadow_swap_service import ShadowSwapRequest, ShadowSwapService
from services.knowledge_sync.bridge import (
    LocalSharedKnowledgeWriter,
    SubprocessAtlasRagSyncRunner,
    _root_fd,
)
from services.orchestrator.catalog import PIPELINES, Pipeline, monthly_sales
from services.orchestrator.masking import Row, apply_masking_rules
from services.orchestrator.warehouse_materializer import (
    InMemoryStagingMaterializer,
    PostgresPgcryptoStagingMaterializer,
    StagingWarehouseMaterializer,
)
from services.warehouse.shadow_swap import (
    InMemoryWarehouseShadowSwapper,
    PostgresWarehouseShadowSwapper,
)

WORKER = Principal(
    principal_id="governed_pipeline",
    subject="governed_pipeline",
    principal_type=PrincipalType.PIPELINE_WORKER,
    roles=("pipeline_worker",),
    authorized_domains=("sales", "finance", "hr"),
    clearance=ClearanceLevel.RESTRICTED,
)
Factory = Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]]


@dataclass
class ControlPlaneResource:
    uow: Factory
    swap: ShadowSwapService
    knowledge: KnowledgeSyncService
    principal: Principal = WORKER


@dataclass
class WarehouseMaterializerResource:
    materializer: StagingWarehouseMaterializer
    control: ControlPlaneResource
    requests: dict[tuple[str, str], ShadowSwapRequest] = field(default_factory=dict)


def configured_pipelines() -> tuple[Pipeline, ...]:
    mode = os.getenv("ATLAS_MONTHLY_ORDERS", "0")
    if mode not in ("0", "1"):
        raise ValueError("Invalid ATLAS_MONTHLY_ORDERS")
    return (monthly_sales(PIPELINES[0]), *PIPELINES[1:]) if mode == "1" else PIPELINES


def create_runtime(
    root: Path,
    *,
    control_dsn: str | None = None,
    warehouse_dsn: str | None = None,
    hash_salt: str | None = None,
    runner: AtlasRagSyncRunner | None = None,
) -> WarehouseMaterializerResource:
    if bool(control_dsn) != bool(warehouse_dsn):
        raise ValueError("INCOMPLETE_POSTGRES_CONFIGURATION")
    uow: Factory
    adapter: StagingWarehouseMaterializer
    if control_dsn and warehouse_dsn:

        @contextmanager
        def control() -> Iterator[ControlPlaneUnitOfWork]:
            with closing(psycopg.connect(control_dsn, autocommit=False, connect_timeout=5)) as conn:
                if conn.info.dbname != "control_plane":
                    raise ValueError("INVALID_CONTROL_DATABASE")
                with PostgresControlPlaneUnitOfWork(conn) as tx:
                    yield tx

        uow = control

        def connect() -> psycopg.Connection[tuple[object, ...]]:
            return psycopg.connect(warehouse_dsn, autocommit=False, connect_timeout=5)

        adapter = PostgresPgcryptoStagingMaterializer(connect, hash_salt=hash_salt or "")
        swap = ShadowSwapService(uow, PostgresWarehouseShadowSwapper(connect))
    else:
        store = InMemoryControlPlaneStore()

        def memory() -> InMemoryControlPlaneUnitOfWork:
            return InMemoryControlPlaneUnitOfWork(store)

        uow = memory
        warehouse = InMemoryWarehouseShadowSwapper()
        now = datetime.now(UTC)
        batches: dict[str, list[Row]] = {
            PIPELINES[0].raw: [
                dict(customer_phone_hash="15500000000", region="east", amount=120, refund_amount=10)
            ],
            PIPELINES[1].raw: [
                dict(account_owner_masked="基准账户所有人", margin=18, department="运营")
            ],
            PIPELINES[2].raw: [
                dict(employee_id_hash="EMP-10001", salary_band=19600, department="运营")
            ],
        }
        pipelines = configured_pipelines()
        if pipelines[0].monthly_orders:
            batches[pipelines[0].raw] = [
                dict(batches[pipelines[0].raw][0], report_month="2026-09", order_id=1)
            ]
        salt = hash_salt or secrets.token_hex(32)
        prior_values = {
            "sales": {"amount": 100},
            "finance": {"margin": 12},
            "hr": {"salary_band": 12000},
        }
        with memory() as tx:
            for p in pipelines:
                tx.domains.create(
                    DomainSpec(
                        domain_id=p.domain,
                        display_name=p.domain,
                        owner="governance",
                        knowledge_dir_relpath=p.domain,
                        created_at=now,
                        updated_at=now,
                    )
                )
                tx.data_assets.create(p.asset)
                tx.asset_bindings.create(
                    AssetBindingSpec(
                        binding_id=p.asset.asset_id + "_binding",
                        asset_id=p.asset.asset_id,
                        domain_id=p.domain,
                        raw_source_ref=p.raw,
                        derived_warehouse_table=p.live,
                        masking_pushed_down=True,
                    )
                )
                previous = dict(batches[p.raw][0]) | prior_values[p.domain]
                baseline = apply_masking_rules([previous], p.asset.schema_columns, hash_salt=salt)[
                    0
                ]
                warehouse.put_live_table(p.live, tuple(baseline), [tuple(baseline.values())])
            tx.commit()
        swap = ShadowSwapService(uow, warehouse)
        adapter = InMemoryStagingMaterializer(warehouse, batches, hash_salt=salt, source_time=now)
    sync = runner or SubprocessAtlasRagSyncRunner(
        root, os.getenv("ATLASRAG_SYNC_EXECUTABLE", "atlasrag")
    )
    return WarehouseMaterializerResource(
        adapter,
        ControlPlaneResource(
            uow, swap, KnowledgeSyncService(uow, LocalSharedKnowledgeWriter(root), sync)
        ),
    )


@resource(description="控制面事务服务与受限数仓写入资源")
def governed_runtime(context: InitResourceContext) -> WarehouseMaterializerResource:
    root = os.getenv("SHARED_KNOWLEDGE_ROOT")
    control = os.getenv("CONTROL_PLANE_POSTGRES_DSN")
    warehouse = os.getenv("WAREHOUSE_WRITER_POSTGRES_DSN")
    if os.getenv("DAGSTER_REQUIRE_POSTGRES") == "1" and not (control and warehouse):
        raise ValueError("INCOMPLETE_POSTGRES_CONFIGURATION")
    if not root and (control or warehouse):
        raise ValueError("SHARED_KNOWLEDGE_ROOT_REQUIRED")
    if context.instance is None:
        raise ValueError("DAGSTER_INSTANCE_REQUIRED")
    if control or warehouse:
        if not root or not Path(root).is_absolute():
            raise ValueError("SHARED_KNOWLEDGE_ROOT_REQUIRED")
        directory = Path(root)
    else:
        directory = Path(context.instance.storage_directory()) / "shared_knowledge"
        if root and Path(root) != directory:
            raise ValueError("LOCAL_KNOWLEDGE_ROOT_REQUIRED")
        with _root_fd(directory, create=True) as fd:
            info = os.fstat(fd)
            if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                raise ValueError("UNSAFE_LOCAL_KNOWLEDGE_ROOT")
    return create_runtime(
        directory,
        control_dsn=control,
        warehouse_dsn=warehouse,
        hash_salt=os.getenv("WAREHOUSE_MASKING_KEY"),
    )
