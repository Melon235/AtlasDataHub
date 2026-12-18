"""Local, two-phase comparison of a governed metric with its document evidence."""

import hashlib
import json
import re
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from services.control_plane.schemas.contracts import (
    ConflictDetectionStage,
    ConflictSeverity,
    LocalEvidenceItem,
    MetricConflictAlert,
    SemanticMetricSpec,
    has_phase1_doc_drift,
)

_CODE = re.compile(r"```(?:sql|postgresql)?[ \t]*+\n?(.*?)```|`([^`\n]+)`", re.I | re.S)
_LABEL = re.compile(r"(?:公式|formula|sql)\s*[:：]\s*", re.I)
_AGG = re.compile(r"(?<![a-z_])(?:sum|avg|count|min|max)\s*\(", re.I)
_RETIRED = re.compile(
    r"(?<!未)(?<!未被)(?<!尚未)(?:已废弃|已停用|停用)|\b(?:deprecated|retired)\b", re.I
)
_UNITS = {
    "CNY_10000": r"万元",
    "CNY_1000": r"千元",
    "CNY": r"人民币|(?<![万千美])元|(?<![a-z_])(?:cny|rmb)(?![a-z_])",
    "USD": r"美元|(?<![a-z_])usd(?![a-z_])",
    "PERCENT": r"%|百分比|\bpercent(?:age)?\b",
    "BPS": r"基点|\bbasis\s+points?\b|\bbps\b",
}
_EXCLUSIONS = {
    "refund": r"(?:扣除|剔除|排除|不含)\s*退款|\b(?:exclud(?:e[sd]?|ing)|net of)\s+(?:the\s+)?refund",
    "cancel": r"(?:扣除|剔除|排除|不含)\s*取消|\bexclud(?:e[sd]?|ing)\s+cancel",
    "tax": r"(?:扣除|剔除|不含)\s*税|\b(?:net of|exclud(?:e[sd]?|ing))\s+tax",
}


def _candidates(content: str) -> Iterator[str]:
    # Treat an entire expression as one candidate, including trailing arithmetic
    # and FILTER clauses. Never compare just the first aggregate in a formula.
    for match in _CODE.finditer(content):
        if match[1] is not None:
            yield match[1]
    # Inline code is typography, not an expression boundary. Keep operators,
    # FILTER clauses and operands on either side of the closing backtick.
    inline = _CODE.sub(lambda m: "\n" if m[1] is not None else m[0], content)
    inline = re.sub(r"\n[ \t]*(?=[+*/-]|filter\s*\()", " ", inline, flags=re.I)
    for line in inline.splitlines():
        for original in re.split(r"[。；，]", line):
            sentence = original.replace("`", "")
            label = _LABEL.search(sentence)
            if label:
                yield sentence[label.end() :].strip().rstrip(".")
            elif aggregate := _AGG.search(sentence):
                # Preserve scalar prefixes such as 100 * SUM(...) when present.
                stripped = sentence.strip().rstrip(".")
                if not sentence[: aggregate.start()].strip() or re.search(
                    r"[+*/(\d-]", sentence[: aggregate.start()]
                ):
                    yield stripped
                else:
                    yield sentence[aggregate.start() :].strip().rstrip(".")
            elif "`" in original and re.search(r"[()+*/-]", sentence):
                yield sentence.strip().rstrip(".")


def _formula(source: str) -> exp.Expression | None:
    if not source.strip() or len(source) > 16384:
        return None
    try:
        tokens = sqlglot.tokenize(source, read="postgres")
        if len(tokens) > 512:
            return None
        depth = 0
        for token in tokens:
            if token.text == "(":
                depth += 1
                if depth > 32:
                    return None
            elif token.text == ")":
                depth -= 1
        statements = sqlglot.parse(source, read="postgres")
        if len(statements) != 1 or (root := statements[0]) is None:
            return None
        if isinstance(root, exp.Select):
            # A scalar SELECT wrapper alone does not alter a formula.
            if len(root.expressions) != 1 or any(
                v for k, v in root.args.items() if k != "expressions"
            ):
                return None
            root = root.expressions[0]
        scalar: exp.Expression = root.unnest()
        if not isinstance(
            scalar,
            (exp.Func, exp.Binary, exp.Unary, exp.Column, exp.Filter, exp.Window, exp.Literal),
        ):
            return None
        nodes = list(scalar.walk())
        for node in reversed(nodes):
            if isinstance(node, exp.Paren):
                node.replace(node.this)
            elif isinstance(node, exp.Identifier) and not node.quoted:
                node.set("this", node.name.lower())
        return scalar
    except (SqlglotError, RecursionError):
        return None


def _units(text: str) -> set[str]:
    # Consume scale-qualified currency declarations before bare currency names.
    normalized = text.lower().replace("人民币万元", "万元").replace("人民币千元", "千元")
    return {unit for unit, pattern in _UNITS.items() if re.search(pattern, normalized)}


def _mentions(node: exp.Expression, term: str) -> bool:
    return any(term in col.name.lower() for col in node.find_all(exp.Column)) or any(
        lit.is_string and term in lit.name.lower() for lit in node.find_all(exp.Literal)
    )


def _deducts(tree: exp.Expression, term: str) -> bool:
    # A deduction is confirmed only when every arithmetic occurrence has
    # negative sign; a nested subtraction or a later addition can undo it.
    signs: list[int] = []
    for column in tree.find_all(exp.Column):
        if term not in column.name.lower():
            continue
        sign = 1
        node: exp.Expression = column
        while (parent := node.parent) is not None:
            if (
                isinstance(parent, exp.Neg)
                or isinstance(parent, exp.Sub)
                and parent.expression is node
            ):
                sign = -sign
            elif not isinstance(parent, (exp.Add, exp.Sub, exp.Sum, exp.Avg, exp.Filter)):
                sign = 0
                break
            node = parent
        signs.append(sign)
    if signs and all(sign < 0 for sign in signs):
        return True
    # Restrict inequality evidence to actual row filters. An inequality inside
    # CASE, or one arm of an OR, need not exclude the matching rows.
    if isinstance(tree, exp.Filter) and isinstance(tree.expression, exp.Where):
        conditions: list[exp.Expression] = [tree.expression.this]
        while conditions:
            condition = conditions.pop()
            if isinstance(condition, exp.And):
                conditions.extend((condition.this, condition.expression))
                continue
            if isinstance(condition, exp.NEQ) and _mentions(condition, term):
                return True
            if (
                isinstance(condition, exp.Not)
                and isinstance(condition.this, (exp.EQ, exp.In, exp.Column))
                and _mentions(condition.this, term)
            ):
                return True
    return False


def _aggregates(tree: exp.Expression) -> set[str]:
    return {
        "COUNT DISTINCT"
        if isinstance(op, exp.Count) and isinstance(op.this, exp.Distinct)
        else op.key.upper()
        for op in tree.find_all(exp.AggFunc)
    }


def _mismatch(db: exp.Expression, doc: exp.Expression) -> str:
    if _aggregates(db) != _aggregates(doc):
        return "Document and registered SQL use different aggregate operators."
    if {col.name for col in db.find_all(exp.Column)} != {
        col.name for col in doc.find_all(exp.Column)
    }:
        return "Document and registered SQL reference different columns."
    arithmetic = (exp.Add, exp.Sub, exp.Mul, exp.Div)
    if [op.key for op in db.find_all(*arithmetic)] != [op.key for op in doc.find_all(*arithmetic)]:
        return "Arithmetic operators differ between document and registered SQL."
    return "Document and registered SQL differ in expression structure, literals or predicates."


_HISTORICAL = re.compile(
    r"^(?:#{1,6}\s*)?(?:(?:历史|旧)(?:口径|公式|单位)|废止前|示例|样例|仅作参考|legacy\b|example\b|historical\b)",
    re.I,
)
_CURRENT_TERM = r"(?:现行|当前|有效口径|正式(?:规定|条款|口径)|本(?:期|季|制度|规定)|自即日|current\b|effective\b)"
_CURRENT_START = re.compile(r"^(?:(?:但|而|但按)\s*)?" + _CURRENT_TERM, re.I)
_RULE_FIELDS = {
    "公式",
    "现行公式",
    "计算公式",
    "formula",
    "sql",
    "计量单位",
    "单位",
    "unit",
    "执行条件",
    "排除项",
    "状态",
    "status",
    "规则",
    "适用条件",
}
_ID_HEADERS = {
    "指标",
    "指标编码",
    "指标名称",
    "metric",
    "metric_code",
    "metric name",
    "metric code",
}


def _metric_passage(metric: SemanticMetricSpec, content: str) -> str:
    """Select the identified metric's cells before interpreting measures or units."""
    identifiers = {metric.metric_code.casefold(), metric.display_name.casefold()}
    output = []
    keys: list[int] = []
    historical_columns: set[int] = set()
    for line in content.splitlines():
        if "|" not in line or "||" in line and not line.lstrip().startswith("|"):
            keys = []
            historical_columns.clear()
            output.append(line)
            continue
        cells = [c.strip().strip("`").strip() for c in line.strip().strip("|").split("|")]
        folded = [c.casefold() for c in cells]
        header = [i for i, c in enumerate(folded) if c in _ID_HEADERS]
        if header:
            keys = header
            historical_columns = {i for i, c in enumerate(folded) if _HISTORICAL.match(c)}
            continue
        if len(cells) == 2 and folded[0] in {"规则项", "项目", "字段", "property", "field"}:
            keys = []
            historical_columns.clear()
            if _CURRENT_START.match(cells[1]):
                output.append(cells[1])
            continue
        if keys:
            if not all(i < len(cells) and folded[i] in identifiers for i in keys):
                continue
        elif len(cells) == 2 and folded[0] in _RULE_FIELDS:
            # A governing document can specify one metric vertically, by property.
            cells = cells[1:]
        elif not identifiers.intersection(folded):
            continue
        for i, cell in enumerate(cells):
            if i in historical_columns:
                continue
            formula, arrow, cached = cell.partition("→")
            if arrow and re.fullmatch(r"[+-]?[0-9.,]+", cached.strip()):
                cell = formula.strip()
            output.append(cell.removeprefix("="))
    clauses = re.split(
        r"(?<=[。；;])|\n|[，,]\s*(?=(?:(?:但|而)\s*)?" + _CURRENT_TERM + ")",
        "\n".join(output),
        flags=re.I,
    )
    selected = []
    history_section = False
    example_line = False
    example_fence = False
    for clause in clauses:
        stripped = clause.strip()
        if example_fence:
            example_fence = not stripped.startswith("```")
            continue
        if _HISTORICAL.search(stripped):
            history_section = stripped.startswith("#")
            example_line = stripped.endswith((":", "：")) and not history_section
            continue
        if stripped.startswith("#") or _CURRENT_START.match(stripped):
            history_section = example_line = False
        if example_line and stripped:
            example_line = False
            example_fence = stripped.startswith("```")
            continue
        if not history_section:
            selected.append(clause)
    return "\n".join(selected)


def _classify(metric: SemanticMetricSpec, content: str) -> tuple[ConflictSeverity, str]:
    prose = _CODE.sub(lambda m: m[2] if m[2] and re.fullmatch(r"[\w\s]+", m[2]) else " ", content)
    unnegated = re.sub(
        r"\b(?:not|never)\s+(?:deprecated|retired)\b|(?:未|未被|尚未)(?:废弃|停用)",
        "",
        prose,
        flags=re.I,
    )
    if metric.is_active and _RETIRED.search(unnegated):
        return (
            ConflictSeverity.CRITICAL,
            "Governing document explicitly retires this active metric.",
        )

    tree = _formula(metric.sql_expression)
    equivalent = False
    unresolved = bool(content.count("```") % 2)
    if tree is not None:
        for index, candidate in enumerate(_candidates(content)):
            if index == 32:
                unresolved = True
                break
            other = _formula(candidate)
            if other is None:
                unresolved = unresolved or bool(candidate.strip())
                continue
            if other != tree:
                return (
                    ConflictSeverity.CRITICAL,
                    _mismatch(tree, other),
                )
            equivalent = True

    # Markdown often formats a declared unit as inline code.
    unit_text = re.sub(
        r"`(万元|千元|元|美元|人民币|USD|CNY|RMB|%|bps|basis points)`", r" \1 ", content, flags=re.I
    )
    expected_units, observed_units = _units(metric.unit or ""), _units(_CODE.sub(" ", unit_text))
    if expected_units and observed_units - expected_units:
        if expected_units & observed_units:
            return ConflictSeverity.MEDIUM, "Mixed currency or scale declarations need review."
        return (
            ConflictSeverity.HIGH,
            "Document currency, scale or unit differs from the registered unit.",
        )
    if tree is not None:
        columns = {col.name.lower() for col in tree.find_all(exp.Column)}
        uncertain = False
        for term, pattern in _EXCLUSIONS.items():
            if re.search(pattern, prose, re.I) and not _deducts(tree, term):
                # CASE, predicates or a pre-netted column may already implement
                # the rule. Ambiguous semantics require review, not a proven discrepancy.
                only_excluded_rows = any(
                    isinstance(where.this, exp.EQ) and _mentions(where.this, term)
                    for where in tree.find_all(exp.Where)
                )
                if not only_excluded_rows and (
                    tree.find(exp.Case, exp.If, exp.Where) or any("net" in c for c in columns)
                ):
                    uncertain = True
                    continue
                return (
                    ConflictSeverity.HIGH,
                    f"Document requires exclusion of {term} from the registered measure.",
                )
        if re.search(r"(?<!不)含税|\b(?:including|inclusive of) tax", prose, re.I) and _deducts(
            tree, "tax"
        ):
            return ConflictSeverity.HIGH, "Document includes tax while the SQL deducts it."
        if uncertain:
            return ConflictSeverity.MEDIUM, "The documented exclusion semantics need review."
    if equivalent and not unresolved:
        return (
            ConflictSeverity.LOW,
            "Document revision changed; the registered formula is confirmed.",
        )
    return (
        ConflictSeverity.MEDIUM,
        "Document revision changed; formula equivalence could not be confirmed.",
    )


def evaluate_metric_evidence(
    metric: SemanticMetricSpec,
    evidence: LocalEvidenceItem,
    *,
    trace_id: str,
    detected_at: datetime | None = None,
) -> MetricConflictAlert | None:
    if (
        metric.domain_id != evidence.domain_id
        or metric.governing_document_id != evidence.document_id
        or not has_phase1_doc_drift(metric, evidence)
    ):
        return None
    severity, summary = _classify(metric, _metric_passage(metric, evidence.content))
    stamp = detected_at if detected_at is not None else datetime.now(UTC)
    if stamp.utcoffset() is None:
        raise ValueError("detected_at must be timezone-aware")
    identity = json.dumps(
        (
            trace_id,
            metric.metric_id,
            evidence.document_id,
            evidence.revision_id,
            evidence.citation_id,
        ),
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    return MetricConflictAlert(
        alert_id="alert_" + hashlib.sha256(identity).hexdigest()[:24],
        trace_id=trace_id,
        domain_id=metric.domain_id,
        metric_id=metric.metric_id,
        metric_code=metric.metric_code,
        conflict_severity=severity,
        detection_stage=ConflictDetectionStage.PHASE_2_FORMULA_SEMANTIC_MISMATCH
        if severity in (ConflictSeverity.CRITICAL, ConflictSeverity.HIGH)
        else ConflictDetectionStage.PHASE_1_REVISION_HASH_DRIFT,
        expected_revision_id=metric.governing_doc_revision_id,
        observed_revision_id=evidence.revision_id,
        expected_content_hash=metric.governing_doc_content_hash,
        observed_content_hash=evidence.content_hash,
        db_sql_expression=metric.sql_expression,
        doc_excerpt=evidence.content.strip()[:512],
        citation_id=evidence.citation_id,
        conflict_summary=summary,
        requires_human_governance=severity != ConflictSeverity.LOW,
        detected_at=stamp.astimezone(UTC),
    )


def detect_metric_conflicts(
    metric: SemanticMetricSpec,
    evidence_items: Sequence[LocalEvidenceItem],
    *,
    trace_id: str,
    detected_at: datetime | None = None,
) -> tuple[MetricConflictAlert, ...]:
    alerts = (
        alert
        for item in evidence_items
        if (
            alert := evaluate_metric_evidence(
                metric, item, trace_id=trace_id, detected_at=detected_at
            )
        )
        is not None
    )
    ranks = list(ConflictSeverity)
    return tuple(sorted(alerts, key=lambda a: (-ranks.index(a.conflict_severity), a.citation_id)))


def confirms_metric_formula(metric: SemanticMetricSpec, evidence: LocalEvidenceItem) -> bool:
    """Require an explicit, unambiguous formula in this metric's current passage."""
    if (
        metric.domain_id != evidence.domain_id
        or metric.governing_document_id != evidence.document_id
    ):
        return False
    severity, _ = _classify(metric, _metric_passage(metric, evidence.content))
    return severity == ConflictSeverity.LOW
