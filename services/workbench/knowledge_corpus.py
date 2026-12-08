"""Business policy publications, review workpapers and their local access manifest."""

import fcntl
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from services.control_plane.schemas.contracts import ClearanceLevel
from services.knowledge_sync.bridge import _root_fd, stage13_document_id
from services.workbench.document_formats import pdf, word, workbook
from services.workbench.enterprise_catalog import CONTROLS, MARKERS, REGISTER, RELATIONS, Relation

POLICY_NAMES = {
    "sales": "revenue_policy",
    "finance": "margin_policy",
    "hr": "headcount_policy",
    "supply_chain": "procurement_policy",
    "risk_compliance": "incident_policy",
}
PROCEDURES = {
    "sales": (
        "逐笔匹配发货单、签收单与渠道结算批次",
        "渠道运营与大区财务共同确认返利所属月份",
        "跨区退换货归属原始成交区域",
    ),
    "finance": (
        "以总账入账日截断会计期间并勾稽明细账",
        "核算经理核对币种、折算日和成本中心",
        "未达账项在次月反向冲销",
    ),
    "hr": (
        "按在岗日期与薪资周期核对人员异动",
        "人事专员与薪酬主管分离复核",
        "追溯补发须引用原工资批次",
    ),
    "supply_chain": (
        "以收货扫描时间和仓库批次核对采购交付",
        "采购、仓管分别确认数量和质量异议",
        "在途转仓不得重复计算可用库存",
    ),
    "risk_compliance": (
        "按事件编号归并重复告警并记录处置期限",
        "内审复核证据链、整改责任人与结案时间",
        "争议样本保留独立审查记录",
    ),
}


@dataclass(frozen=True)
class Publication:
    relation: Relation
    path: str
    title: str
    classification: ClearanceLevel
    acl: tuple[str, ...]
    marker: str
    rule: str
    practice: bool

    def render(self) -> bytes:
        r = self.relation
        topic = self.title
        formula = r.formula
        unit = r.unit
        rule = "执行登记口径。"
        if self.rule == "formula":
            formula = (
                "SUM(amount - refund_amount)"
                if r.name == "sales_orders_masked"
                else "COUNT(DISTINCT " + r.measure + ")"
            )
        elif self.rule == "unit":
            unit = "万元" if r.unit == "CNY" else "USD"
        elif self.rule == "exclude":
            rule = "核算时剔除取消单。"
        elif self.rule == "retire":
            rule = "该指标已停用，归档后仅供稽核。"
        proc = PROCEDURES[r.domain]
        paragraphs = [
            topic + "。本规程用于" + r.title + "的季度核算与异常复核。",
            f"核算对象 {r.code}。{proc[r.index % 3]}。",
            f"现行规则：{rule}",
            f"责任分工：{proc[(r.index + 1) % 3]}。证据标记 {self.marker}。",
        ]
        term, basis, inspection = CONTROLS[r.domain][r.index]
        paragraphs.insert(0, f"{term} · {inspection if self.practice else basis}")
        paragraphs.append(
            f"{'抽样复核' if self.practice else '确认依据'}：{inspection if self.practice else basis}"
        )
        if self.rule == "history":
            paragraphs.append(
                {
                    3: "历史口径（已废止）：AVG(legacy_value)。",
                    4: "示例（仅作参考）：AVG(reference_value)。",
                    5: "本次修订更新签核与归档步骤，现行公式和计量单位继续有效。",
                }[r.index]
            )
        rows = [
            ["指标编码", "指标名称", "现行公式", "计量单位", "执行条件"],
            [r.code, r.title, formula, unit, rule],
        ]
        rows[0].extend(["控制要点", "抽检下限", "控制说明"])
        rows[1].extend([term, str(5 + r.index), inspection if self.practice else basis])
        if self.practice:
            paragraphs = [
                f"{topic} · {term}。{inspection}该项抽检下限为{5 + r.index}笔，全部异常记录纳入复验。",
                f"按季度冻结样本总体；每条差异登记责任人、证据编号与复验日期。{proc[(r.index + 1) % 3]}。",
                f"签字归档时保留原抽样结果及复核意见。证据标记 {self.marker}。",
            ]
            rows = [
                ["指标编码", "指标名称", "抽样项目", "抽检下限", "复核依据"],
                [r.code, r.title, term, str(5 + r.index), inspection],
                [r.code, r.title, "差异复验", "全部异常记录", "由独立复核人签章后关闭"],
            ]
        else:
            paragraphs[0] = (
                f"{r.title}核算政策 · {term}。{basis} 计量单位：{unit}。现行公式：{formula}。{rule}"
            )
            paragraphs.append(f"{term}的数量和金额采用同一截止时点；控制责任人按月复核异常样本。")
        if self.rule == "history":
            rows.append(
                [
                    "settlement_reference",
                    "其他指标",
                    "AVG(prior_balance)",
                    "USD",
                    "辅助核算",
                    "对账余额",
                    "10",
                    "单独列示",
                ]
            )
        grid = ["| " + " | ".join(row) + " |" for row in rows]
        ext = self.path.rsplit(".", 1)[1]
        if ext == "docx":
            return word(topic, paragraphs, rows)
        if ext == "xlsx":
            return workbook(topic, paragraphs, rows)
        if ext == "pdf":
            return pdf([[topic, *paragraphs], [topic + " 核算明细", *grid]])
        if ext == "md":
            return (
                "# "
                + topic
                + "\n\n## 执行范围\n"
                + "\n\n".join(paragraphs)
                + "\n\n## 核算口径\n"
                + grid[0]
                + "\n|"
                + "---|" * len(rows[0])
                + "\n"
                + "\n".join(grid[1:])
                + ("\n\n```sql\n" + formula + "\n```\n" if not self.practice else "\n")
            ).encode()
        return (
            "\n\n".join(
                [
                    (
                        f"{topic} · {r.code}。{term}：{basis} 现行规则：{rule} 现行公式：{formula}。计量单位：{unit}。"
                        if not self.practice
                        else paragraphs[0]
                    ),
                    "一、适用范围",
                    *(paragraphs[1:] if self.practice else paragraphs[2:]),
                    "三、归档要求",
                    proc[2],
                ]
            )
            + "\n"
        ).encode()


def publications() -> tuple[Publication, ...]:
    result = []
    for d, domain in enumerate(REGISTER):
        metrics = [r for r in RELATIONS if r.domain == domain and r.index < 9]
        counts = dict(
            pdf=4,
            docx=(4, 3, 4, 3, 4)[d],
            xlsx=(3, 4, 3, 4, 4)[d],
            md=(4, 4, 4, 3, 3)[d],
            txt=(3, 3, 3, 4, 3)[d],
        )
        formats = list(counts)
        for i in range(18):
            r = metrics[i % 9]
            preferred = "md" if i == 0 and d < 3 else formats[(i + d) % 5]
            ext = preferred if counts[preferred] else max(counts, key=lambda kind: counts[kind])
            counts[ext] -= 1
            practice = i >= 9
            slug = (POLICY_NAMES[domain] if i == 0 else r.name) + ("_review" if practice else "")
            rule = "normal"
            if i < 3:
                rule = ("formula", "unit", "exclude", "retire")[(d * 3 + i) % 4]
            elif i < 6:
                rule = "history"
            level = r.level
            acl = [domain + "-reader", "governance-admin"]
            marker = MARKERS.get(domain, "CNRY_SALES_SHARED_C32D")
            if practice:
                level = (
                    ClearanceLevel.PUBLIC_INTERNAL,
                    ClearanceLevel.INTERNAL,
                    ClearanceLevel.CONFIDENTIAL,
                    ClearanceLevel.RESTRICTED,
                )[i % 4]
                if level == ClearanceLevel.RESTRICTED:
                    acl = ["governance-admin"]
                    marker = "CNRY_" + domain.upper() + "_RESTR_81F9"
                elif domain != "sales":
                    marker = f"CNRY_{domain.upper()}_{level.value}_436E"
                else:
                    region = "west" if i % 2 else "east"
                    acl = ["sales-" + region, "governance-admin"]
                    marker = MARKERS[region]
            result.append(
                Publication(
                    r,
                    f"{domain}/{slug}.{ext}",
                    r.title + ("季末抽检底稿" if practice else "核算政策"),
                    level,
                    tuple(acl),
                    marker,
                    rule,
                    practice,
                )
            )
    return tuple(result)


PUBLICATIONS = publications()
POLICY_PATH = {p.relation.code: p.path for p in PUBLICATIONS if not p.practice}


def _check_existing_manifest(root_fd: int) -> None:
    def unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError
        return fields

    limit = 1024 * 1024
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    known = {p.path: p for p in PUBLICATIONS}
    seen: set[str] = set()
    try:
        fd = os.open(".atlasrag-mcp.json", flags, dir_fd=root_fd)
        with os.fdopen(fd, "rb") as manifest:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > limit:
                raise ValueError
            raw = manifest.read(limit + 1)
            if len(raw) > limit:
                raise ValueError
            documents = json.loads(raw, object_pairs_hook=unique_fields)["documents"]
        if not isinstance(documents, list) or not documents:
            raise ValueError
        for item in documents:
            path = item["path"]
            p = known[path]
            acl = item["acl_principals"]
            if (
                path in seen
                or item["domain_id"] != p.relation.domain
                or item["document_id"] != stage13_document_id(path)
                or not ClearanceLevel(item["classification"]).allows(p.classification)
                or not isinstance(acl, list)
                or not acl
                or not set(acl).issubset(p.acl)
                or not isinstance(item["document_version"], str)
                or not item["document_version"].strip()
            ):
                raise ValueError
            seen.add(path)
            domain, leaf = path.split("/")
            directory = os.open(domain, flags | os.O_DIRECTORY, dir_fd=root_fd)
            try:
                info = os.stat(leaf, dir_fd=directory, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError
            finally:
                os.close(directory)
    except (ValueError, KeyError, TypeError, OSError, RecursionError):
        raise ValueError("invalid knowledge manifest") from None


def materialize_corpus(root: Path, *, reuse_manifest: bool = False) -> None:
    with _root_fd(root, create=True) as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if reuse_manifest and ".atlasrag-mcp.json" in os.listdir(fd):
            _check_existing_manifest(fd)
            return
        if os.listdir(fd):
            raise FileExistsError("Knowledge root must be empty")
        flags = os.O_WRONLY | os.O_NOFOLLOW | os.O_CREAT | os.O_EXCL
        manifest = []
        for domain in REGISTER:
            os.mkdir(domain, 0o750, dir_fd=fd)
            sub = os.open(domain, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            try:
                for p in PUBLICATIONS:
                    if p.relation.domain != domain:
                        continue
                    with os.fdopen(
                        os.open(p.path.split("/")[1], flags, 0o640, dir_fd=sub), "wb"
                    ) as f:
                        f.write(p.render())
                    manifest.append(
                        dict(
                            path=p.path,
                            document_id=stage13_document_id(p.path),
                            domain_id=domain,
                            classification=p.classification.value,
                            acl_principals=p.acl,
                            document_version="v2",
                        )
                    )
            finally:
                os.close(sub)
        with os.fdopen(os.open(".atlasrag-mcp.json", flags, 0o640, dir_fd=fd), "wb") as f:
            f.write(json.dumps({"documents": manifest}, ensure_ascii=False).encode())
