"""Deterministic intent selection and a single, schema-constrained SQL correction."""

import re
from difflib import get_close_matches

from services.assistant.state import AssistantPlan, AssistantQueryRequest
from services.control_plane.schemas.contracts import Principal, RetryClass
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError

METRICS = {
    "sales": ("east_region_revenue", "orders_masked", ("销售", "华东", "销售额", "revenue")),
    "finance": ("net_operating_margin", "revenue_ledger_masked", ("财务", "利润", "margin")),
    "hr": ("department_headcount", "payroll_masked_v1", ("人力", "薪资", "人数", "headcount")),
}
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


def route_intent(principal: Principal, request: AssistantQueryRequest) -> AssistantPlan:
    try:
        domains = principal.resolve_effective_domains(request.requested_domains)
    except ValueError:
        raise AuthorizationDeniedError from None
    question = request.question.lower()
    mentioned = [
        domain
        for domain, (_, _, words) in METRICS.items()
        if any(word in question for word in words)
    ]
    if any(domain not in domains for domain in mentioned):
        raise AuthorizationDeniedError
    inferred = mentioned[0] if len(mentioned) == 1 else None
    domain = request.metric_domain_id or next(
        (d for d, (code, _, _) in METRICS.items() if code == request.metric_code), inferred
    )
    if domain is None and request.metric_code:
        if len(domains) != 1:
            raise ScopeValidationError
        domain = domains[0]
    if domain and domain not in domains:
        raise AuthorizationDeniedError
    code, asset, _ = METRICS.get(domain or "", (None, None, ()))
    lineage = request.include_lineage_asset_id
    if "血缘" in question and lineage is None:
        lineage = asset or METRICS.get(domains[0], ("", "", ()))[1] or None
    metric_code = request.metric_code or code
    terms = [request.question]
    if domain in METRICS and metric_code == code:
        terms.extend([METRICS[domain][2][0], str(code)])
    return AssistantPlan(
        rag_query=" ".join(dict.fromkeys(terms))[:4096],
        domains=(domain,) if domain else domains,
        metric_domain_id=domain,
        metric_code=metric_code,
        sql=request.sql_override,
        asset_id=asset or lineage,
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
