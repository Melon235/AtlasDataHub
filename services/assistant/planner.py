"""Deterministic intent selection and a single, schema-constrained SQL correction."""

import re
from difflib import get_close_matches
from typing import NamedTuple

from services.assistant.state import AssistantPlan, AssistantQueryRequest
from services.control_plane.schemas.contracts import Principal, RetryClass
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError

# Domain-level language can reject an explicit out-of-scope intent even when
# the caller has no permission to load that domain's catalog.
DOMAIN_WORDS = {
    "sales": ("销售", "华东", "华西", "sales"),
    "finance": ("财务", "总账", "利润率", "finance"),
    "hr": ("人力", "薪资", "人事", "human resources", "hr"),
    "supply_chain": ("供应链", "供应商评分", "采购订单", "supply chain"),
    "risk_compliance": ("风控", "内审", "反舞弊", "risk compliance"),
}
SYNONYMS = {
    "revenue": ("销售额", "营收"),
    "margin": ("利润率", "营业利润率"),
    "headcount": ("部门人数", "人员统计"),
    "库存水位": ("库存水平",),
    "渠道返利": ("渠道返点",),
    "退款核销": ("退单冲销",),
    "薪资": ("工资",),
    "反舞弊": ("反欺诈",),
    "履约时长": ("配送用时", "delivery lead time"),
    "供应商平均评分": ("供应商评分", "supplier rating"),
    "月度实发薪资": ("实发工资", "net pay"),
    "应收账款": ("accounts receivable", "应收余额"),
    "应付账款": ("accounts payable", "应付余额"),
    "采购订单": ("purchase order value", "采购额"),
    "在岗": ("在编人数",),
    "反舞弊预警": ("fraud warnings",),
    "期权归属": ("option vesting",),
}


class CatalogRoutingEntry(NamedTuple):
    domain: str
    code: str
    title: str
    table: str
    asset_id: str
    document_id: str


def _mentions(question: str, term: str) -> bool:
    if term.isascii():
        return bool(re.search(r"(?<![a-z0-9])" + re.escape(term) + r"(?![a-z0-9])", question))
    return term in question


REPAIRABLE = (RetryClass.SYNTAX_REPAIRABLE, RetryClass.SCHEMA_MISMATCH_REPAIRABLE)

_SIMPLE_QUERY = re.compile(
    r"\s*SELECT\s+(?:(SUM|AVG|COUNT|MIN|MAX)\(\s*([a-z_]\w*)\s*\)|([a-z_]\w*))\s+FROM(?:\s+([a-z_][\w.]*))?",
    re.I | re.ASCII,
)


def _simple_query(sql: str) -> re.Match[str] | None:
    # Remove the optional terminator once. Do not backtrack over two adjacent
    # whitespace runs on the untrusted request while holding the Python GIL.
    whitespace = " \t\r\n\f\v"
    return _SIMPLE_QUERY.fullmatch(sql.rstrip(whitespace).removesuffix(";").rstrip(whitespace))


def candidate_table(sql: str | None) -> str | None:
    match = _simple_query(sql) if sql else None
    return match[4].lower() if match and match[4] else None


def route_intent(
    principal: Principal,
    request: AssistantQueryRequest,
    catalog: tuple[CatalogRoutingEntry, ...] = (),
    *,
    allow_ambiguous: bool = False,
) -> AssistantPlan:
    try:
        domains = principal.resolve_effective_domains(request.requested_domains)
    except ValueError:
        raise AuthorizationDeniedError from None
    question = request.question.lower()
    mentioned = {
        d for d, words in DOMAIN_WORDS.items() if any(_mentions(question, w) for w in (*words, d))
    }
    if (
        mentioned.difference(domains)
        or request.metric_domain_id
        and request.metric_domain_id not in domains
    ):
        raise AuthorizationDeniedError
    candidates = [
        e
        for e in catalog
        if e.domain in domains
        and (not mentioned or e.domain in mentioned)
        and (not request.metric_domain_id or e.domain == request.metric_domain_id)
    ]
    selected = None
    if request.metric_code:
        matches = [e for e in candidates if e.code == request.metric_code]
        if len(matches) != 1:
            raise AuthorizationDeniedError
        selected = matches[0]
    else:
        scored = []
        for e in candidates:
            name = e.table.rsplit(".", 1)[-1]
            terms = {
                e.code,
                e.title.lower(),
                name,
                name.replace("_", " "),
                e.code.replace("_", " "),
            }
            short = re.sub(
                r"(?:平均评分|完成数|金额|余额|均分|时长|数量|次数|总数|人数|销量|评分)$",
                "",
                e.title,
            )
            if len(short) >= 2:
                terms.add(short)
            for key, words in SYNONYMS.items():
                if key in e.title.lower() or key in e.code:
                    terms.update(words)
            weight = max((len(term) for term in terms if _mentions(question, term)), default=0)
            if weight:
                scored.append((weight, e))
        if scored:
            best = max(score for score, _ in scored)
            winners = [e for score, e in scored if score == best]
            if len(winners) == 1:
                selected = winners[0]
            elif not allow_ambiguous:
                raise ScopeValidationError
        elif mentioned and len(candidates) == 1 and not request.sql_override:
            selected = candidates[0]
        elif mentioned and not request.sql_override and not candidates:
            raise AuthorizationDeniedError
    if selected and mentioned.difference({selected.domain}) and allow_ambiguous:
        selected = None
    if selected and mentioned.difference({selected.domain}):
        raise ScopeValidationError
    domain = (
        selected.domain
        if selected
        else request.metric_domain_id or (next(iter(mentioned)) if len(mentioned) == 1 else None)
    )
    lineage = request.include_lineage_asset_id or (
        selected.asset_id if selected and "血缘" in question else None
    )
    return AssistantPlan(
        rag_query=(
            " ".join(dict.fromkeys([request.question, selected.code, selected.title]))
            if selected
            else request.question
        )[:4096],
        governing_document_id=selected.document_id if selected else None,
        domains=(domain,) if domain else domains,
        metric_domain_id=domain,
        metric_code=selected.code if selected else None,
        sql=request.sql_override,
        asset_id=selected.asset_id if selected else lineage,
        lineage_asset_id=lineage,
    )


def rewrite_retryable_sql(
    sql: str, retry_class: RetryClass, table: str, columns: tuple[str, ...]
) -> str | None:
    if retry_class not in REPAIRABLE or not re.fullmatch(r"[a-z_]\w*\.[a-z_]\w*", table, re.ASCII):
        return None
    # Only correct a single projection. Never discard predicates or change an explicit relation.
    match = _simple_query(sql)
    if not match or match[4] and match[4].lower() not in (table, table.split(".")[1]):
        return None
    name = (match[2] or match[3]).lower()
    if name not in columns:
        choices = get_close_matches(name, columns, n=2, cutoff=0.7)
        if len(choices) != 1:
            return None
        name = choices[0]
    if not re.fullmatch(r"[a-z_]\w*", name, re.ASCII):
        return None
    projection = f"{match[1].upper()}({name})" if match[1] else name
    corrected = f"SELECT {projection} FROM {table}"
    return corrected if corrected != sql.strip() else None
