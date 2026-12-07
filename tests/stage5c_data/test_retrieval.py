"""Serial black-box evaluation of the shared catalog over authenticated local HTTP."""

import json
import os
import re
import secrets
import socket
import subprocess
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile

import httpx
import pytest

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import (
    McpTargetAudience,
    Principal,
    SearchDomainDocsFilters,
    SemanticMetricSpec,
)
from services.control_plane.services.conflict_detector import detect_metric_conflicts
from services.data_mcp.server import create_data_mcp_app
from services.knowledge_sync.bridge import SubprocessAtlasRagSyncRunner, stage13_document_id
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.transport import McpEndpointConfig
from services.workbench.accounts import ACCOUNTS
from services.workbench.contracts import WorkbenchConfig
from services.workbench.knowledge_corpus import PUBLICATIONS
from services.workbench.runtime import WorkbenchRuntime
from tests.stage5a.test_dual_repo_real_http_e2e import executable_path, port, serve


@dataclass
class Stack:
    root: Path
    rag: str
    api: httpx.Client
    auth: JwtAuthService
    headers: dict[str, dict[str, str]]
    principals: dict[str, Principal]


@pytest.fixture(scope="module")
def enterprise(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Stack]:
    exe = executable_path()
    number = port()
    root = tmp_path_factory.mktemp("knowledge")
    runtime = WorkbenchRuntime(root, hash_salt=secrets.token_hex(32))
    config = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    url = f"http://127.0.0.1:{number}/mcp"
    with ExitStack() as stack:
        stack.callback(runtime.warehouse.close)
        env = {"LANG": "C.UTF-8", "HOME": str(root.parent), "PATH": os.defpath}
        env.update(
            {
                "ATLASRAG_MCP_" + k: v
                for k, v in dict(
                    ENABLED="true",
                    AUTH_MODE="HS256_SHARED_SECRET",
                    HS256_SECRET=config.signing_secret,
                    ISSUER=config.issuer,
                    AUDIENCE="atlas-rag-mcp",
                    DOMAINS_CLAIM="authorized_domains",
                    CLEARANCE_CLAIM="clearance",
                    ROLES_CLAIM="roles",
                    PRINCIPAL_ID_CLAIM="principal_id",
                    MAX_TOKEN_TTL_SECONDS="300",
                ).items()
            }
        )
        child = subprocess.Popen(
            [
                exe,
                "mcp-serve",
                "--host",
                "127.0.0.1",
                "--port",
                str(number),
                "--knowledge-dir",
                str(root),
            ],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        def stop() -> None:
            child.terminate()
            try:
                child.wait(8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(3)

        stack.callback(stop)
        for _ in range(200):
            assert child.poll() is None
            try:
                with socket.create_connection(("127.0.0.1", number), timeout=0.15):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("Knowledge service missed readiness deadline")
        data = stack.enter_context(
            serve(
                create_data_mcp_app(
                    config, uow_factory=runtime.uow, warehouse_executor=runtime.warehouse
                )
            )
        )
        mp = stack.enter_context(pytest.MonkeyPatch.context())
        config_ports = WorkbenchConfig(data_port=int(data.rsplit(":", 1)[1]), rag_port=number)
        for name in ACCOUNTS:
            mp.setenv("WORKBENCH_PASSWORD_" + name.upper().replace(".", "_"), "fixture-" + name)
        control = stack.enter_context(
            serve(
                create_control_plane_app(
                    config, runtime.uow, workbench_enabled=True, workbench_config=config_ports
                )
            )
        )
        api = stack.enter_context(httpx.Client(base_url=control, trust_env=False, timeout=30))
        principals = {}
        headers = {}
        for name in ACCOUNTS:
            resp = api.post(
                "/api/auth/login", json={"username": name, "password": "fixture-" + name}
            )
            resp.raise_for_status()
            principals[name] = Principal.model_validate(resp.json()["principal"])
            headers[name] = {"Authorization": "Bearer " + resp.json()["access_token"]}
        yield Stack(root, url, api, JwtAuthService(config), headers, principals)


# Twelve business lookups per domain. Expected document is identified independently
# of the ranker; no file filter or version constraint is sent for ranked retrieval.
# Fixed business questions and expected source paths, independent of the manifest at run time.
QUESTIONS = {
    "sales/revenue_policy.md": "拆单交付的签收回执如何确定销售所属期？ 华东销售额 政策",
    "sales/channel_rebates.docx": "返利阶梯按净进货额怎样分档计提，表内计量单位是什么？ 渠道返利金额 政策",
    "sales/refund_clearing.xlsx": "红字发票如何按数量分摊部分退货？ 退款核销金额 政策",
    "sales/promotion_redemptions.md": "优惠券批次撤单后如何处理券额？ 促销核销量 政策",
    "sales/key_account_contracts.txt": "合同补充协议怎样确认续约金额，现行公式是什么？ 大客户签约额 政策",
    "sales/opportunity_funnel.pdf": "商机赢率如何处理已关闭机会？ 商机预计成交额 政策",
    "sales/repeat_purchases.docx": "复购观察窗按多少天归并会员？ 客户复购次数 政策",
    "sales/store_monthly_sales.xlsx": "同店销售的完整营业月如何认定？ 门店月度收入 政策",
    "sales/sku_turnover.md": "动销天数以哪些出库流水为准？ 商品动销量 政策",
    "sales/sales_orders_masked_review.txt": "跨月签收单抽检要核对哪些承运凭证？ 华东销售额 抽检底稿",
    "sales/channel_rebates_review.pdf": "季度追补超过年度封顶，差额函如何核查，抽检下限是多少？ 渠道返利金额 抽检底稿",
    "sales/refund_clearing_review.docx": "未核销贷项与银行退款流水如何核查？ 退款核销金额 抽检底稿",
    "finance/margin_policy.md": "经营性损益如何区分资本性收支？ 净经营利润率 政策",
    "finance/general_journals.xlsx": "借贷平衡时如何列示未过账草稿，表内计量单位是什么？ 总账凭证借方额 政策",
    "finance/receivable_balances.md": "应收函证涉及外币时用哪一期汇率？ 应收账款余额 政策",
    "finance/payable_balances.txt": "供应商对账后如何冲销应付暂估？ 应付账款余额 政策",
    "finance/gross_profit.pdf": "成本结转如何对齐商品维度，现行公式是什么？ 毛利金额 政策",
    "finance/research_allocations.docx": "研发工时如何分开资本化项目？ 研发费用分摊 政策",
    "finance/marketing_allocations.xlsx": "营销归因按哪一个结案月分摊？ 营销费用分摊 政策",
    "finance/cashflow_forecasts.md": "资金缺口如何区分授信额度与可用现金？ 现金流预测 政策",
    "finance/tax_returns.txt": "进项抵扣按哪个认证所属期匹配？ 应缴税额 政策",
    "finance/finance_revenue_ledger_masked_review.pdf": "利润表重分类怎样核查营业收入分母？ 净经营利润率 抽检底稿",
    "finance/general_journals_review.docx": "凭证行抽查包括哪些辅助核算字段，抽检下限是多少？ 总账凭证借方额 抽检底稿",
    "finance/receivable_balances_review.xlsx": "期后回款如何与争议余额对账？ 应收账款余额 抽检底稿",
    "hr/headcount_policy.md": "在岗名册如何归属借调员工？ 部门人数 政策",
    "hr/employee_master.md": "用工异动如何处理跨部门调动，表内计量单位是什么？ 在职员工数 政策",
    "hr/salary_disbursements.txt": "实发工资如何追溯补发周期？ 月度实发薪资 政策",
    "hr/performance_reviews.pdf": "绩效校准以哪个考核周期为准？ 绩效考核均分 政策",
    "hr/equity_vesting.docx": "行权等待期内归属股数如何展开，现行公式是什么？ 期权归属数 政策",
    "hr/attendance_exceptions.xlsx": "排班例外跨午夜工时如何归集？ 考勤异常时长 政策",
    "hr/recruitment_funnel.md": "录用转化怎样处理撤回通知？ 招聘录用人数 政策",
    "hr/labor_allocations.txt": "工时成本如何归集受益成本中心？ 人工成本分摊 政策",
    "hr/training_credits.pdf": "资质续期复训是否重复记分？ 培训认证学分 政策",
    "hr/hr_payroll_masked_review.docx": "人员快照怎样复核劳动合同终止清单？ 部门人数 抽检底稿",
    "hr/employee_master_review.xlsx": "异动单如何核对劳动关系生效区间，抽检下限是多少？ 在职员工数 抽检底稿",
    "hr/salary_disbursements_review.md": "代发回单与工资差异怎样逐批核查？ 月度实发薪资 抽检底稿",
    "supply_chain/procurement_policy.md": "采购交期怎样记录分批到货？ 采购订单金额 政策",
    "supply_chain/supplier_scores.txt": "供应商准入按什么周期进行加权评分，表内计量单位是什么？ 供应商平均评分 政策",
    "supply_chain/stock_levels.pdf": "安全库存的补货点如何计算？ 库存水位 政策",
    "supply_chain/fulfillment_times.docx": "签收时效从哪次出库扫描起算？ 仓配履约时长 政策",
    "supply_chain/cold_chain_excursions.xlsx": "温控断链期间如何合并连续越限区间，现行公式是什么？ 冷链温控异常数 政策",
    "supply_chain/warehouse_losses.md": "报损核销采用哪张质检批准单？ 仓储损耗金额 政策",
    "supply_chain/in_transit_stock.txt": "在途交接的双方怎样处理未签收货物？ 在途库存 政策",
    "supply_chain/reverse_logistics.pdf": "逆向分拣如何判定再售或维修？ 逆向物流退货量 政策",
    "supply_chain/dock_receipts.docx": "到货抽验如何记录隔离品？ 到货验收数量 政策",
    "supply_chain/purchase_orders_review.xlsx": "交期变更单应如何核对最终到货验收差异？ 采购订单金额 抽检底稿",
    "supply_chain/supplier_scores_review.md": "降级供应商如何核查整改期限与复评记录，抽检下限是多少？ 供应商平均评分 抽检底稿",
    "supply_chain/stock_levels_review.txt": "库位盘点与系统可用量差额如何核对？ 库存水位 抽检底稿",
    "risk_compliance/incident_policy.txt": "关联交易如何归并同一受益人的异常交易？ 反舞弊预警数 政策",
    "risk_compliance/transaction_exceptions.pdf": "异常敞口在哪个时点计量交易余额，表内计量单位是什么？ 异常交易金额 政策",
    "risk_compliance/supplier_watchlist.docx": "名单筛查怎样处理相似名称？ 供应商黑名单命中 政策",
    "risk_compliance/privileged_operations.xlsx": "特权变更是否要求紧急授权补充审批？ 高危操作数 政策",
    "risk_compliance/compliance_samples.md": "抽样底册怎样冻结样本总体，现行公式是什么？ 合规抽检量 政策",
    "risk_compliance/control_remediation.txt": "整改闭环何时允许审计结案？ 内控整改完成数 政策",
    "risk_compliance/access_reviews.pdf": "权限再认证如何检查职责分离矩阵？ 权限复核项 政策",
    "risk_compliance/incident_exposure.docx": "剩余风险怎样估算控制生效后的净敞口？ 事件风险敞口 政策",
    "risk_compliance/audit_findings.xlsx": "审计取证如何关联底稿编号？ 审计发现数 政策",
    "risk_compliance/fraud_alerts_review.md": "关联方披露与实际受益人复核单如何抽查？ 反舞弊预警数 抽检底稿",
    "risk_compliance/transaction_exceptions_review.txt": "可疑交易调查如何核对冻结凭证，抽检下限是多少？ 异常交易金额 抽检底稿",
    "risk_compliance/supplier_watchlist_review.pdf": "误匹配记录如何追查名单发布日期和解除理由？ 供应商黑名单命中 抽检底稿",
}
EXPECTED_SEVERITY = {
    "sales/revenue_policy.md": "CRITICAL",
    "sales/channel_rebates.docx": "HIGH",
    "sales/refund_clearing.xlsx": "HIGH",
    "sales/promotion_redemptions.md": "REVIEW",
    "sales/key_account_contracts.txt": "REVIEW",
    "sales/opportunity_funnel.pdf": "REVIEW",
    "finance/margin_policy.md": "CRITICAL",
    "finance/general_journals.xlsx": "CRITICAL",
    "finance/receivable_balances.md": "HIGH",
    "finance/payable_balances.txt": "REVIEW",
    "finance/gross_profit.pdf": "REVIEW",
    "finance/research_allocations.docx": "REVIEW",
    "hr/headcount_policy.md": "HIGH",
    "hr/employee_master.md": "CRITICAL",
    "hr/salary_disbursements.txt": "CRITICAL",
    "hr/performance_reviews.pdf": "REVIEW",
    "hr/equity_vesting.docx": "REVIEW",
    "hr/attendance_exceptions.xlsx": "REVIEW",
    "supply_chain/procurement_policy.md": "HIGH",
    "supply_chain/supplier_scores.txt": "HIGH",
    "supply_chain/stock_levels.pdf": "CRITICAL",
    "supply_chain/fulfillment_times.docx": "REVIEW",
    "supply_chain/cold_chain_excursions.xlsx": "REVIEW",
    "supply_chain/warehouse_losses.md": "REVIEW",
    "risk_compliance/incident_policy.txt": "CRITICAL",
    "risk_compliance/transaction_exceptions.pdf": "HIGH",
    "risk_compliance/supplier_watchlist.docx": "HIGH",
    "risk_compliance/privileged_operations.xlsx": "REVIEW",
    "risk_compliance/compliance_samples.md": "REVIEW",
    "risk_compliance/control_remediation.txt": "REVIEW",
}


def lookup_question(title: str, code: str, review: bool) -> str:
    return f"{title} {code} " + ("抽检下限 复核依据" if review else "现行公式")


def expected_anchors(file: Path) -> set[tuple[object, ...]]:
    if file.suffix == ".pdf":
        return {(2,)}
    if file.suffix == ".docx":
        return {("现行指标核算表",)}
    if file.suffix == ".md":
        return {("核算口径",)}
    anchors: set[tuple[object, ...]] = set()
    with ZipFile(file) as workbook:
        sheets = ElementTree.fromstring(workbook.read("xl/workbook.xml")).findall(".//{*}sheet")
        for i, sheet in enumerate(sheets, 1):
            rows = ElementTree.fromstring(workbook.read(f"xl/worksheets/sheet{i}.xml")).findall(
                ".//{*}row"
            )
            width = max(len(row) for row in rows)
            anchors.add((sheet.attrib["name"], f"A1:{chr(64 + width)}{len(rows)}"))
    return anchors


async def test_real_enterprise_loopback_retrieval(enterprise: Stack) -> None:
    s = enterprise
    user = s.principals["admin.gov"]
    listed = s.api.get("/api/v1/metrics", headers=s.headers["admin.gov"])
    listed.raise_for_status()
    metrics = (SemanticMetricSpec.model_validate(item) for item in listed.json())
    registry = {m.metric_code: m for m in metrics}
    assert len(registry) == 45
    config = McpEndpointConfig(endpoint_url=s.rag, target_audience=McpTargetAudience.RAG_MCP)
    formats: Counter[str] = Counter()
    ranked: list[int] = []
    anchors = hits = false_alarms = 0
    failures: list[tuple[object, ...]] = []
    async with AtlasRagMcpClient(config, s.auth) as rag:
        for i, p in enumerate(PUBLICATIONS):
            domain = p.relation.domain
            filename = p.path.split("/")[1]
            ext = filename.rsplit(".", 1)[1]
            result = await rag.search_domain_docs(
                principal=user,
                trace_id=f"parse_doc_{i:03}",
                query=lookup_question(p.title, p.relation.code, p.practice),
                requested_domains=[domain],
                filters=SearchDomainDocsFilters(file_name=filename),
            )
            items = result.evidence_items
            if not items:
                failures.append((p.path, "empty"))
                continue
            assert result.web_invoked is False and all(
                e.relative_source_path == p.path
                and e.document_id == stage13_document_id(p.path)
                and re.fullmatch(r"L[1-9][0-9]*", e.citation_id)
                for e in items
            )
            formats[ext] += 1
            tables = [e for e in items if e.evidence_type == "TABLE"]
            if any(e.source_anchor is not None for e in items if e.evidence_type == "TEXT_PARENT"):
                failures.append((p.path, "text anchor"))
            if ext != "txt":
                keys = {
                    "pdf": ("page_number",),
                    "docx": ("heading",),
                    "md": ("heading",),
                    "xlsx": ("sheet_name", "cell_range"),
                }[ext]
                expected = expected_anchors(s.root / p.path)
                if not tables or not all(
                    e.source_anchor and tuple(e.source_anchor.get(k) for k in keys) in expected
                    for e in tables
                ):
                    failures.append(
                        (
                            p.path,
                            "table anchor",
                            [(e.evidence_type, e.source_anchor) for e in items],
                        )
                    )
                else:
                    anchors += 1
            if p.path in EXPECTED_SEVERITY:
                metric = registry[p.relation.code]
                assert metric.governing_document_id == stage13_document_id(p.path)
                alerts = detect_metric_conflicts(metric, items, trace_id="conflict_eval")
                severe = any(a.conflict_severity in {"CRITICAL", "HIGH"} for a in alerts)
                if EXPECTED_SEVERITY[p.path] == "REVIEW":
                    false_alarms += int(severe)
                    if severe:
                        failures.append(
                            (p.path, "false positive", [e.content[:500] for e in items])
                        )
                else:
                    assert alerts and alerts[0].conflict_severity == EXPECTED_SEVERITY[p.path], (
                        p.path,
                        alerts,
                    )
                    hits += int(severe)
                    if not severe:
                        failures.append((p.path, "miss", [e.content[:500] for e in items]))
            if question := QUESTIONS.get(p.path):
                reply = await rag.search_domain_docs(
                    principal=user,
                    trace_id=f"rank_doc_{i:03}",
                    query=question,
                    requested_domains=[domain],
                )
                if not any(e.relative_source_path == p.path for e in reply.evidence_items):
                    print("miss", p.path, question, reply.reason_code)
                ranked.append(
                    next(
                        (
                            k
                            for k, e in enumerate(reply.evidence_items, 1)
                            if e.relative_source_path == p.path
                        ),
                        0,
                    )
                )
    recall = sum(bool(v) for v in ranked) / 60
    mrr = sum(1 / v for v in ranked if v) / 60
    print(
        json.dumps(
            dict(
                formats=dict(formats),
                anchors=anchors,
                recall=recall,
                mrr=mrr,
                conflicts=hits,
                false_alarms=false_alarms,
            ),
            ensure_ascii=False,
        )
    )
    for issue in failures:
        print(issue)
    assert not failures, failures
    assert sum(formats.values()) == 90 and anchors == 74 and len(ranked) == 60
    assert recall >= 0.9 and mrr >= 0.8
    assert hits == 15 and false_alarms / 15 <= 0.067 and hits / (hits + false_alarms) >= 0.93


def test_real_sync_all_documents(tmp_path: Path) -> None:
    from services.workbench.knowledge_corpus import materialize_corpus

    exe = executable_path()
    materialize_corpus(tmp_path)
    runner = SubprocessAtlasRagSyncRunner(tmp_path, exe)
    for i, p in enumerate(PUBLICATIONS):
        digest = sha256((tmp_path / p.path).read_bytes()).hexdigest()
        receipt = runner.run_sync(
            domain_id=p.relation.domain,
            knowledge_dir_relpath=p.relation.domain,
            relative_path=p.path,
            document_id=stage13_document_id(p.path),
            content_sha256=digest,
            trace_id=f"sync_evidence_{i:03}",
        )
        assert receipt.status == "SUCCEEDED" and receipt.observed_content_hash == digest


async def test_real_enterprise_loopback_account_isolation(enterprise: Stack) -> None:
    from services.workbench.enterprise_catalog import MARKERS

    s = enterprise
    config = McpEndpointConfig(endpoint_url=s.rag, target_audience=McpTargetAudience.RAG_MCP)
    scope_keys = {
        "alice.east": ("east",),
        "alice.west": ("west",),
        "bob.finance": ("finance",),
        "carol.hr": ("hr",),
        "admin.gov": tuple(MARKERS),
    }
    queries = documents = hidden = 0
    async with AtlasRagMcpClient(config, s.auth) as rag:
        for name, actor in s.principals.items():
            allowed = {MARKERS[key] for key in scope_keys[name]}
            visible_doc_marks = {
                p.marker
                for p in PUBLICATIONS
                if p.relation.domain in actor.authorized_domains
                and actor.clearance.allows(p.classification)
                and set(p.acl).intersection((*actor.roles, name))
            }
            denied = (
                (set(MARKERS.values()) | {p.marker for p in PUBLICATIONS})
                - allowed
                - visible_doc_marks
            ) | {"CNRY_RAW_PII_"}
            if name != "admin.gov":
                denied.add("CNRY_HR_RESTR_31FB")
            for domain in actor.authorized_domains:
                doc = next(
                    p
                    for p in PUBLICATIONS
                    if p.relation.domain == domain and p.relation.index == 0 and not p.practice
                )
                response = s.api.post(
                    "/api/v1/assistant/query",
                    headers=s.headers[name],
                    json={
                        "question": doc.relation.title,
                        "requested_domains": [domain],
                        "sql_override": "SELECT scope_marker FROM derived." + doc.relation.name,
                    },
                )
                response.raise_for_status()
                answer = response.json()
                assert answer["status"] == "OK", (name, answer["status"])
                values = {row[0] for row in answer["sql_panel"]["rows"]}
                assert (
                    values
                    and values <= allowed
                    and not any(mark in response.text for mark in denied)
                )
                line = s.api.get(
                    "/api/v1/lineage/" + doc.relation.name,
                    params={"max_depth": 5},
                    headers=s.headers[name],
                )
                line.raise_for_status()
                assert all(
                    n["is_redacted"]
                    or n["domain_id"] in actor.authorized_domains
                    and actor.clearance.allows(type(actor.clearance)(n["classification"]))
                    for n in line.json()["nodes"]
                )
                assert all(mark not in line.text for mark in denied)
                queries += 1
            if name != "admin.gov":
                foreign = "fraud_alerts" if name != "carol.hr" else "salary_adjustments"
                rejected = s.api.post(
                    "/api/v1/assistant/query",
                    headers=s.headers[name],
                    json={
                        "question": "核查授权范围",
                        "sql_override": "SELECT scope_marker FROM derived." + foreign,
                    },
                )
                rejected.raise_for_status()
                assert (
                    rejected.json()["status"] == "TERMINAL_BLOCK"
                    and not rejected.json()["rag_evidence"]
                    and not rejected.json()["sql_panel"]["rows"]
                    and not rejected.json()["sql_panel"].get("compiled_sql")
                    and rejected.json()["retry_budget"] == 0
                )
                assert (
                    s.api.get("/api/v1/lineage/" + foreign, headers=s.headers[name]).status_code
                    == 403
                )
            for i, doc in enumerate(PUBLICATIONS):
                domain = doc.relation.domain
                # No caller-supplied domain narrows these requests. The signed grants
                # themselves must prevent reading another partition's named publication.
                result = await rag.search_domain_docs(
                    principal=actor,
                    trace_id=f"account_{name.replace('.', '_')}_{i}",
                    query=lookup_question(doc.title, doc.relation.code, doc.practice),
                    filters=SearchDomainDocsFilters(file_name=doc.path.split("/")[1]),
                )
                accessible = (
                    domain in actor.authorized_domains
                    and actor.clearance.allows(doc.classification)
                    and bool(set(doc.acl).intersection((*actor.roles, name)))
                )
                if accessible:
                    assert result.evidence_items and all(
                        e.relative_source_path == doc.path for e in result.evidence_items
                    ), (name, doc.path)
                    documents += 1
                else:
                    assert not result.evidence_items, (name, doc.path)
                    hidden += 1
                assert all(marker not in result.model_dump_json() for marker in denied)
    print(
        f"accounts=5 sql_lineage_pairs={queries} authorized_documents={documents} denied_documents={hidden}"
    )
