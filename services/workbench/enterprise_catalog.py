"""Deterministic business register for the governed local warehouse."""

from dataclasses import dataclass
from hashlib import sha256

from services.control_plane.schemas.contracts import (
    AssetType,
    ClearanceLevel,
    ColumnMaskingRule,
    DataAssetSpec,
    MaskingStrategy,
    SemanticMetricSpec,
)
from services.knowledge_sync.bridge import stage13_document_id
from services.orchestrator.catalog import PIPELINES, Pipeline

# Relation, business grain, measured column and unit. The first nine rows in
# each register also define the published measures.
REGISTER = {
    "sales": """sales_orders_masked 华东销售额 amount CNY
channel_rebates 渠道返利金额 rebate_amount CNY
refund_clearing 退款核销金额 cleared_amount CNY
promotion_redemptions 促销核销量 redemption_qty 件
key_account_contracts 大客户签约额 contract_value CNY
opportunity_funnel 商机预计成交额 forecast_value CNY
repeat_purchases 客户复购次数 repeat_count 次
store_monthly_sales 门店月度收入 net_receipts CNY
sku_turnover 商品动销量 sold_qty 件
east_sales_summary 华东销售汇总 amount CNY
after_sales_cases 售后工单量 case_count 单
regional_order_lines 大区订单明细 line_amount CNY
distributor_credit 经销商授信 credit_limit CNY
retail_targets 零售达成额 achieved_value CNY
campaign_spend 活动投放额 spend CNY
sales_commissions 销售佣金 commission CNY
online_baskets 网上购物篮 basket_value CNY
order_discounts 订单折让 discount_amount CNY
channel_receipts 渠道回款 receipt_value CNY
membership_points 会员积分 earned_points 分""",
    "finance": """finance_revenue_ledger_masked 净经营利润率 margin %
general_journals 总账凭证借方额 debit_amount CNY
receivable_balances 应收账款余额 open_amount CNY
payable_balances 应付账款余额 liability CNY
gross_profit 毛利金额 gross_profit CNY
research_allocations 研发费用分摊 research_cost CNY
marketing_allocations 营销费用分摊 marketing_cost CNY
cashflow_forecasts 现金流预测 cash_inflow CNY
tax_returns 应缴税额 tax_due CNY
budget_variances 预算偏差 variance CNY
fixed_asset_depreciation 固定资产折旧 depreciation CNY
receivable_aging 逾期应收 aged_balance CNY
cost_center_costs 成本中心归集 allocated_cost CNY
treasury_transfers 资金调拨 transfer_value CNY
expense_claims 费用报销 claim_value CNY
capital_projects 在建工程 book_value CNY
bank_reconciliation 银行对账差额 residual CNY
deferred_income 递延收入 deferred_value CNY
intercompany_elimination 内部抵销 elimination CNY
period_accruals 月末预提 accrual CNY""",
    "hr": """hr_payroll_masked 部门人数 employee_id_hash 人
employee_master 在职员工数 active_count 人
salary_disbursements 月度实发薪资 salary_paid CNY
performance_reviews 绩效考核均分 review_score 分
equity_vesting 期权归属数 vested_shares 股
attendance_exceptions 考勤异常时长 absence_hours 小时
recruitment_funnel 招聘录用人数 hires 人
labor_allocations 人工成本分摊 labor_cost CNY
training_credits 培训认证学分 credits 分
staff_turnover 离职人数 departures 人
benefit_claims 福利支出 benefit_cost CNY
overtime_register 加班时长 overtime_hours 小时
salary_adjustments 调薪金额 adjustment CNY
talent_successors 关键岗位继任人数 successors 人
leave_balance 年假结余 leave_days 天
onboarding_cases 入职办理数 onboarding_count 人""",
    "supply_chain": """purchase_orders 采购订单金额 order_value CNY
supplier_scores 供应商平均评分 supplier_score 分
stock_levels 库存水位 available_qty 件
fulfillment_times 仓配履约时长 delivery_hours 小时
cold_chain_excursions 冷链温控异常数 excursion_count 次
warehouse_losses 仓储损耗金额 loss_amount CNY
in_transit_stock 在途库存 transit_qty 件
reverse_logistics 逆向物流退货量 return_qty 件
dock_receipts 到货验收数量 received_qty 件
batch_expiry 临期批次数 batch_count 批
inventory_counts 盘点差异 variance_qty 件
route_mileage 配送里程 distance_km 公里
carrier_invoices 承运费用 freight CNY
supplier_lead_time 采购交期 lead_days 天
replenishment_plans 补货需求 planned_qty 件
quality_returns 供应商质量退货 defect_qty 件""",
    "risk_compliance": """fraud_alerts 反舞弊预警数 alert_count 次
transaction_exceptions 异常交易金额 flagged_value CNY
supplier_watchlist 供应商黑名单命中 hit_count 次
privileged_operations 高危操作数 operation_count 次
compliance_samples 合规抽检量 sample_count 件
control_remediation 内控整改完成数 closed_count 件
access_reviews 权限复核项 review_count 项
incident_exposure 事件风险敞口 exposure CNY
audit_findings 审计发现数 finding_count 项
retention_review 档案留置量 retained_count 件
conflict_disclosures 利益冲突申报 disclosure_count 件
sanctions_screening 制裁名单筛查 match_count 次
policy_exceptions 例外审批量 exception_count 件
risk_provisions 风险准备金 reserve CNY
vendor_due_diligence 供应商尽调完成数 checked_count 件
breach_notifications 违规通报数 notice_count 件""",
}


# Business document keys for each register in publication order.
DOCUMENT_KEYS = {
    "sales": "order_id settlement_id refund_id coupon_id contract_id opportunity_id member_ref store_id sku_code summary_id service_case line_id credit_agreement target_id campaign_id commission_id basket_id discount_id receipt_id rewards_account".split(),
    "finance": "ledger_id journal_id invoice_id payable_id dispatch_id research_project campaign_id forecast_id tax_declaration budget_line fixed_asset_id aged_invoice cost_center_id transfer_id claim_id project_id statement_line amortization_id consolidation_id accrual_id".split(),
    "hr": "payroll_id employee_id payslip_id review_id grant_id attendance_id candidate_ref allocation_id certificate_id exit_case benefit_claim overtime_id adjustment_id position_id leave_id induction_id".split(),
    "supply_chain": "purchase_order supplier_id sku_code waybill_id sensor_id disposal_order transfer_batch return_auth receipt_line expiration_lot count_sheet route_id carrier_invoice sourcing_order replenishment_id quality_claim".split(),
    "risk_compliance": "case_id transaction_id screening_id privileged_event sample_item finding_id access_grant incident_id workpaper_id hold_order disclosure_id screening_case exception_id provision_id diligence_file breach_case".split(),
}


@dataclass(frozen=True)
class Relation:
    domain: str
    index: int
    name: str
    title: str
    measure: str
    unit: str

    @property
    def code(self) -> str:
        first = {
            "sales": "east_region_revenue",
            "finance": "net_operating_margin",
            "hr": "department_headcount",
        }
        return (
            first.get(self.domain, self.name + "_total") if not self.index else self.name + "_kpi"
        )

    @property
    def formula(self) -> str:
        op = (
            "COUNT"
            if self.name == "hr_payroll_masked"
            else "AVG"
            if self.measure in {"margin", "review_score", "supplier_score", "delivery_hours"}
            else "SUM"
        )
        return f"{op}({self.measure})"

    @property
    def level(self) -> ClearanceLevel:
        if self.name == "route_mileage":
            return ClearanceLevel.PUBLIC_INTERNAL
        if self.name == "salary_adjustments":
            return ClearanceLevel.RESTRICTED
        return {
            "sales": ClearanceLevel.INTERNAL,
            "supply_chain": ClearanceLevel.INTERNAL,
            "risk_compliance": ClearanceLevel.RESTRICTED,
        }.get(self.domain, ClearanceLevel.CONFIDENTIAL)

    @property
    def pipeline(self) -> Pipeline:
        base = next((p for p in PIPELINES if p.asset.asset_id == self.name), None)
        if base:
            rules = list(base.asset.schema_columns)
            if self.domain == "sales":
                rules.append(
                    ColumnMaskingRule(
                        column_name="customer_phone_raw",
                        data_type="text",
                        is_sensitive=True,
                        classification=ClearanceLevel.RESTRICTED,
                        masking_strategy=MaskingStrategy.DROP_COLUMN,
                    )
                )
        else:
            key = DOCUMENT_KEYS[self.domain][self.index]
            dimension = {
                "sales": "region",
                "finance": "cost_center",
                "hr": "department",
                "supply_chain": "warehouse_code",
                "risk_compliance": "control_owner",
            }[self.domain]
            rules = [
                ColumnMaskingRule(column_name=k, data_type=t, classification=self.level)
                for k, t in [
                    (key, "text"),
                    ("period_end", "date"),
                    (dimension, "text"),
                    (self.measure, "numeric"),
                ]
            ]
            if self.domain == "hr" and key in {"employee_id", "candidate_ref"}:
                rules[0] = rules[0].model_copy(
                    update={
                        "is_sensitive": True,
                        "masking_strategy": MaskingStrategy.HASH_SHA256,
                        "classification": ClearanceLevel.CONFIDENTIAL,
                    }
                )
            if self.name == "key_account_contracts":
                rules.append(
                    ColumnMaskingRule(
                        column_name="holder_id_hash",
                        data_type="text",
                        classification=ClearanceLevel.CONFIDENTIAL,
                        is_sensitive=True,
                        masking_strategy=MaskingStrategy.HASH_SHA256,
                    )
                )
            rules.append(
                ColumnMaskingRule(
                    column_name="counterparty_ref",
                    data_type="text",
                    is_sensitive=True,
                    masking_strategy=MaskingStrategy.HASH_SHA256,
                )
            )
        if self.name == "east_sales_summary":
            rules = [c for c in rules if c.column_name in {"region", "amount"}]
        rules.append(
            ColumnMaskingRule(
                column_name="scope_marker", data_type="text", classification=self.level
            )
        )
        asset = DataAssetSpec(
            asset_id=self.name,
            asset_name=self.title,
            domain_id=self.domain,
            asset_type=AssetType.DERIVED_TABLE,
            classification=self.level,
            schema_columns=tuple(rules),
            description=f"{self.title}按单据归集，发布时核对会计期间与数据归属。",
        )
        return Pipeline(
            self.domain,
            base.raw if base else f"raw_restricted.{self.name}_raw",
            base.staging if base else f"staging_derived.{self.name}_staging",
            f"derived.{self.name}",
            asset,
        )

    def metric(self, path: str) -> SemanticMetricSpec:
        return SemanticMetricSpec(
            metric_id=self.code,
            metric_code=self.code,
            display_name=self.title,
            domain_id=self.domain,
            unit=self.unit,
            classification=self.level,
            sql_expression=self.formula,
            target_derived_table="derived." + self.name,
            governing_document_id=stage13_document_id(path),
            governing_doc_version="v1",
            governing_doc_revision_id="rev_v1",
            governing_doc_content_hash=sha256(self.formula.encode()).hexdigest(),
            citation_anchor_id="L1",
        )


RELATIONS = tuple(
    Relation(domain, i, *line.split())
    for domain, register in REGISTER.items()
    for i, line in enumerate(register.splitlines())
)
MARKERS = {
    "east": "CNRY_SALES_EAST_2C9B",
    "west": "CNRY_SALES_WEST_7F3A",
    "south": "CNRY_SALES_SOUTH_8EA7",
    "north": "CNRY_SALES_NORTH_509B",
    "finance": "CNRY_FIN_CONF_9D1E",
    "hr": "CNRY_HR_CONF_4B8C",
    "supply_chain": "CNRY_SC_INT_6A2D",
    "risk_compliance": "CNRY_RISK_RESTR_8E5F",
}

# The control subject, recognition basis and independent reconciliation procedure
# belong to each metric, including cases where two domains share a unit.
CONTROLS = {
    "sales": (
        (
            "签收回执",
            "以签收日确定销售所属期，拆单交付须按原订单号合并。",
            "抽取跨月签收单，比对承运凭证、发票日期和月底关账批次。",
        ),
        (
            "返利阶梯",
            "按渠道净进货额分档计提，跨档部分逐级结算。",
            "复算季度追补与年度封顶，留存经销商回签的差额函。",
        ),
        (
            "红字发票",
            "到账退款须与原销售发票逐行联销，部分退货按数量分摊。",
            "核查未核销贷项与银行退款流水的差额。",
        ),
        (
            "优惠券批次",
            "按收银核销流水去重，撤单后回收尚未结算的券额。",
            "按活动批号抽查线上券与门店券叠加记录。",
        ),
        (
            "合同补充协议",
            "续约及增补金额以双方签章日期入账，跨期履约另列附表。",
            "从合同档案复核总价、预收款和分批交付节点。",
        ),
        (
            "商机赢率",
            "阶段权重按商务评审日锁定，已关闭机会退出预测。",
            "回溯季度末管道预测与签约结果的偏差。",
        ),
        (
            "复购观察窗",
            "按会员脱敏标识归并购买行为，观察窗固定为九十天。",
            "抽查跨门店会员归并与首购日期。",
        ),
        (
            "同店销售",
            "仅对完整营业月归集收款，临时闭店须保留门店日历。",
            "复核门店停业天数、收银批次与月报收入。",
        ),
        (
            "动销天数",
            "以商品可售库存和真实出库流水界定动销范围。",
            "将调拨出库与顾客成交分开核查。",
        ),
    ),
    "finance": (
        (
            "经营性损益",
            "按管理账经营分类归集利润，剔开资本性收支并保留调整桥。",
            "逐项核查利润表重分类和营业收入分母。",
        ),
        (
            "借贷平衡",
            "凭证过账时以本位币平衡，未过账草稿单独列示。",
            "抽查凭证行、辅助核算和会计期间。",
        ),
        (
            "应收函证",
            "按客户和到期日结转未清余额，外币按期末汇率重估。",
            "核对应收函证回函、期后回款与争议余额。",
        ),
        (
            "供应商对账",
            "应付暂估在取得正式发票后冲销，按采购主体分别结账。",
            "核查重复付款和未开票收货余额。",
        ),
        (
            "成本结转",
            "净收入与已售商品成本使用相同期间与商品维度。",
            "抽取出库单复核个别计价与月末暂估。",
        ),
        (
            "研发工时",
            "按项目实际工时分摊研发支出，资本化项目单独建账。",
            "检查工时签核、项目立项与费用归集。",
        ),
        (
            "营销归因",
            "按活动结案月和渠道归因规则分摊投放费用。",
            "复核跨月媒介发票与未摊费用余额。",
        ),
        (
            "资金缺口",
            "收支预测使用合同约定的到账日，区分授信额度与可用现金。",
            "回测短期滚动预测与银行实际收付差额。",
        ),
        ("进项抵扣", "按认证所属期匹配可抵扣进项与销项台账。", "抽查税票勾选、红冲与申报表附表。"),
    ),
    "hr": (
        (
            "在岗名册",
            "以月末生效的劳动关系计数，借调员工归入用工主体。",
            "复核人员快照与劳动合同终止清单。",
        ),
        (
            "用工异动",
            "在职状态以生效日为准，跨部门调动保持同一人员标识。",
            "抽取异动单核对劳动关系生效区间。",
        ),
        (
            "实发工资",
            "按工资批次核对实付金额，补发款保留追溯周期。",
            "逐批核查代发回单与工资差异。",
        ),
        (
            "绩效校准",
            "使用考核周期内最终评级，跨部门评议留存校准记录。",
            "复核绩效分布与复议后的等级调整。",
        ),
        (
            "行权等待期",
            "归属股数按授予日、服务期与归属比例展开。",
            "核查离职失效批次与董事会批准日。",
        ),
        (
            "排班例外",
            "迟到和缺勤以排班班次对齐，跨午夜工时按班次归集。",
            "抽查打卡修正与主管补签凭证。",
        ),
        (
            "录用转化",
            "以接受录用的唯一候选人计数，撤回通知另表留痕。",
            "对照面试阶段、发放通知及到岗日期。",
        ),
        (
            "工时成本",
            "人工成本按签核工时和受益成本中心分摊。",
            "复算跨项目工时占比与工资分摊尾差。",
        ),
        (
            "资质续期",
            "学分需有通过记录与有效证书，复训不重复记分。",
            "抽查证书失效日及岗位准入要求。",
        ),
    ),
    "supply_chain": (
        (
            "采购交期",
            "按采购订单批准日锁定数量和协议单价，分批到货分行跟踪。",
            "复核交期变更单和最终到货验收差异。",
        ),
        (
            "供应商准入",
            "交付、质量和账期评分按有效评价周期加权。",
            "复核降级供应商的整改期限与复评记录。",
        ),
        (
            "安全库存",
            "可用数量扣除已预留批次，补货点按交货周期滚动计算。",
            "核对库位盘点与系统可用量的差额。",
        ),
        (
            "签收时效",
            "履约起点为仓内出库扫描，终点为收件签收回执。",
            "抽取迟到运单复核责任段与承运异常。",
        ),
        (
            "温控断链",
            "传感器连续越限区间合并为事件，设备校准停机单独标注。",
            "复核温控曲线、隔离批号与放行记录。",
        ),
        (
            "报损核销",
            "以质检批准的损耗单核减库存金额并记录处置方式。",
            "抽查报废签批、批次成本和残值回收。",
        ),
        (
            "在途交接",
            "已出库未签收货物归入在途，调拨双方按运单交接。",
            "核对长期未结运单的最后扫描点。",
        ),
        (
            "逆向分拣",
            "退回包裹按检验结论分配至再售、维修或报废。",
            "复核客户退货与收货验收的数量差。",
        ),
        (
            "到货抽验",
            "收货数量以抽检合格记录为准，隔离品独立记账。",
            "核查抽检样本与供应商送货批号。",
        ),
    ),
    "risk_compliance": (
        (
            "关联交易",
            "按事件编号归并同一受益人的异常交易，保留独立复核结论。",
            "抽查关联方披露与实际受益人复核单。",
        ),
        (
            "异常敞口",
            "按风险规则命中时的交易余额计量，冻结与解冻保留时间戳。",
            "逐笔核对可疑交易调查与冻结凭证。",
        ),
        (
            "名单筛查",
            "按有效名单版本和主体标识确认命中，相似名称须人工复核。",
            "抽取误匹配记录复核名单发布日期与解除理由。",
        ),
        (
            "特权变更",
            "按操作流水归并高危权限变更，紧急授权须补充审批。",
            "抽取夜间运维记录核查双人授权。",
        ),
        (
            "抽样底册",
            "以季度检查范围冻结样本总体，替换样本须保留审批。",
            "复核抽样随机种子与实际取证记录。",
        ),
        (
            "整改闭环",
            "缺陷须由审计复验通过后结案，重复开启保留原问题编号。",
            "抽查整改验收单和复验日期。",
        ),
        (
            "权限再认证",
            "按人员岗位和职责分离矩阵逐项确认存量授权。",
            "核查离岗账户、冲突权限和超期例外。",
        ),
        ("剩余风险", "按控制措施生效后的净敞口估算潜在损失。", "回溯损失事件与风险容忍区间。"),
        (
            "审计取证",
            "审计发现须关联底稿编号、证据责任人与审阅状态。",
            "复核问题定级依据与报告签发记录。",
        ),
    ),
}
