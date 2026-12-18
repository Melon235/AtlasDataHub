from dataclasses import dataclass, replace

from services.control_plane.schemas.contracts import (
    AssetType,
    ClearanceLevel,
    ColumnMaskingRule,
    DataAssetSpec,
    MaskingStrategy,
)


@dataclass(frozen=True)
class Pipeline:
    domain: str
    raw: str
    staging: str
    live: str
    asset: DataAssetSpec
    monthly_orders: bool = False


def monthly_sales(p: Pipeline) -> Pipeline:
    """Opt-in schema for a registered, nonpersonal sequence key on monthly orders."""
    if p.domain != "sales" or any(
        r.column_name in ("report_month", "order_id") for r in p.asset.schema_columns
    ):
        raise ValueError("Invalid monthly sales pipeline")
    columns = (
        *p.asset.schema_columns,
        ColumnMaskingRule(column_name="report_month", data_type="text"),
        ColumnMaskingRule(column_name="order_id", data_type="bigint"),
    )
    return replace(
        p, asset=p.asset.model_copy(update={"schema_columns": columns}), monthly_orders=True
    )


def _pipeline(
    domain: str,
    source: str,
    stage: str,
    target: str,
    columns: tuple[tuple[str, str, MaskingStrategy], ...],
) -> Pipeline:
    rules = tuple(
        ColumnMaskingRule(
            column_name=name,
            data_type=dtype,
            is_sensitive=strategy != MaskingStrategy.NONE,
            masking_strategy=strategy,
        )
        for name, dtype, strategy in columns
    )
    return Pipeline(
        domain,
        "raw_restricted." + source,
        "staging_derived." + stage,
        "derived." + target,
        DataAssetSpec(
            asset_id=target,
            domain_id=domain,
            asset_name=target,
            asset_type=AssetType.DERIVED_TABLE,
            classification=ClearanceLevel.INTERNAL
            if domain == "sales"
            else ClearanceLevel.CONFIDENTIAL,
            schema_columns=rules,
        ),
    )


M = MaskingStrategy
PIPELINES = (
    _pipeline(
        "sales",
        "sales_orders_raw",
        "sales_orders_masked_staging",
        "sales_orders_masked",
        (
            ("customer_phone_hash", "text", M.HASH_SHA256),
            ("region", "text", M.NONE),
            ("amount", "numeric", M.NONE),
            ("refund_amount", "numeric", M.NONE),
        ),
    ),
    _pipeline(
        "finance",
        "finance_ledger_raw",
        "finance_ledger_masked_staging",
        "finance_revenue_ledger_masked",
        (
            ("account_owner_masked", "text", M.PARTIAL_MASK),
            ("margin", "numeric", M.NONE),
            ("department", "text", M.NONE),
        ),
    ),
    _pipeline(
        "hr",
        "hr_payroll",
        "hr_payroll_masked_staging",
        "hr_payroll_masked",
        (
            ("employee_id_hash", "text", M.HASH_SHA256),
            ("salary_band", "text", M.GENERALIZE),
            ("department", "text", M.NONE),
        ),
    ),
)
