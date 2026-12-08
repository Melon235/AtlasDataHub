"""Async StateGraph with one bounded schema repair and a sealed terminal branch."""

from typing import Any

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph

from services.assistant.planner import (
    REPAIRABLE,
    CatalogRoutingEntry,
    rewrite_retryable_sql,
    route_intent,
)
from services.assistant.state import (
    AssistantExecutionOutput,
    AssistantGraphState,
    AssistantPlan,
    AssistantQueryRequest,
    AssistantQueryResponse,
    AssistantToolPort,
)
from services.assistant.synthesizer import AnswerSynthesizer, SynthesizedAnswer
from services.control_plane.schemas.contracts import McpTraceCorrelation, Principal
from services.control_plane.services.errors import AuthorizationDeniedError


def build_assistant_graph(
    port: AssistantToolPort,
    synthesizer: AnswerSynthesizer,
    catalog: tuple[CatalogRoutingEntry, ...] = (),
    *,
    model_planning: bool = False,
) -> CompiledStateGraph[AssistantGraphState, None, AssistantGraphState, AssistantGraphState]:
    def update(state: AssistantGraphState, node: str, **values: Any) -> dict[str, Any]:
        return {"graph_trace": [*state.get("graph_trace", []), node], **values}

    def route(state: AssistantGraphState) -> dict[str, Any]:
        req = AssistantQueryRequest.model_validate(state["request"])
        plan = route_intent(
            Principal.model_validate(state["principal"]),
            req,
            catalog,
            allow_ambiguous=model_planning and not req.sql_override and not req.metric_code,
        )
        return update(
            state,
            "route_intent",
            plan=plan.model_dump(mode="json"),
            attempts=0,
            retry_budget=req.max_retry_attempts,
        )

    async def prepare(state: AssistantGraphState) -> dict[str, Any]:
        plan = await port.prepare(AssistantPlan.model_validate(state["plan"]))
        return update(state, "prepare_execution", plan=plan.model_dump(mode="json"))

    async def execute(state: AssistantGraphState) -> dict[str, Any]:
        attempt = state["attempts"] + 1
        out = await port.execute(AssistantPlan.model_validate(state["plan"]), attempt)
        if out.blocked:
            out = out.sealed()
        return update(
            state, "execute_fanout", execution=out.model_dump(mode="json"), attempts=attempt
        )

    def choose(state: AssistantGraphState) -> str:
        out = AssistantExecutionOutput.model_validate(state["execution"])
        if out.blocked:
            return "emit_terminal_block"
        if (
            state["retry_budget"]
            and out.sql_panel
            and out.sql_panel.retry_class in REPAIRABLE
            and out.sql_panel.decision_outcome == "REPAIRABLE_REJECT"
        ):
            return "rewrite_retryable_sql"
        return "synthesize_answer"

    async def repair(state: AssistantGraphState) -> dict[str, Any]:
        plan = AssistantPlan.model_validate(state["plan"])
        panel = AssistantExecutionOutput.model_validate(state["execution"]).sql_panel
        schema = await port.schema(plan)
        sql = (
            rewrite_retryable_sql(plan.sql, panel.retry_class, *schema)
            if panel and schema and plan.sql
            else None
        )
        return update(
            state,
            "rewrite_retryable_sql",
            retry_budget=0,
            plan=plan.model_copy(update={"sql": sql}).model_dump(mode="json"),
        )

    def finish(
        state: AssistantGraphState,
        node: str,
        out: AssistantExecutionOutput,
        answer: str | SynthesizedAnswer,
    ) -> dict[str, Any]:
        trace = McpTraceCorrelation.from_trace_id(state["trace_id"])
        restricted = out.blocked or out.status == "DENIED"
        if isinstance(answer, SynthesizedAnswer) and answer.notice:
            out = out.model_copy(update={"boundary_notice": answer.notice})
        response = AssistantQueryResponse(
            **out.model_dump(),
            trace_id=trace.correlation_id,
            mcp_session_id=trace.mcp_session_id,
            attempts=state["attempts"],
            retry_budget=0,
            synthesizer_mode="local"
            if restricted
            else answer.mode
            if isinstance(answer, SynthesizedAnswer)
            else synthesizer.mode,
            synthesizer_model=answer.model
            if isinstance(answer, SynthesizedAnswer) and not restricted
            else None,
            llm_planner_used=not restricted and bool(state["plan"].get("llm_planner_used")),
            answer_markdown=answer.text if isinstance(answer, SynthesizedAnswer) else answer,
            graph_trace=(*state["graph_trace"], node),
        )
        return update(state, node, response=response.model_dump(mode="json"), retry_budget=0)

    def terminal(state: AssistantGraphState) -> dict[str, Any]:
        return finish(
            state,
            "emit_terminal_block",
            AssistantExecutionOutput.model_validate(state["execution"]).sealed(),
            "安全策略已终止查询。",
        )

    async def synthesize(state: AssistantGraphState) -> dict[str, Any]:
        out = AssistantExecutionOutput.model_validate(state["execution"])
        asset = AssistantPlan.model_validate(state["plan"]).lineage_asset_id
        if asset and out.status != "DENIED":
            try:
                lineage = await port.lineage(asset)
            except AuthorizationDeniedError:
                out = AssistantExecutionOutput(status="DENIED")
            else:
                out = out.model_copy(update={"lineage_summary": lineage})
        if out.status == "DENIED":
            return finish(state, "synthesize_answer", out, "当前授权不允许交付该查询结果。")
        return finish(state, "synthesize_answer", out, await synthesizer.synthesize(out))

    g = StateGraph(AssistantGraphState)
    g.add_node("route_intent", route, input_schema=AssistantGraphState)
    g.add_node("prepare_execution", prepare, input_schema=AssistantGraphState)
    g.add_node("execute_fanout", execute, input_schema=AssistantGraphState)
    g.add_node("rewrite_retryable_sql", repair, input_schema=AssistantGraphState)
    g.add_node("emit_terminal_block", terminal, input_schema=AssistantGraphState)
    g.add_node("synthesize_answer", synthesize, input_schema=AssistantGraphState)
    g.add_edge(START, "route_intent")
    g.add_edge("route_intent", "prepare_execution")
    g.add_edge("prepare_execution", "execute_fanout")
    g.add_conditional_edges(
        "execute_fanout",
        choose,
        ["emit_terminal_block", "rewrite_retryable_sql", "synthesize_answer"],
    )
    g.add_conditional_edges(
        "rewrite_retryable_sql",
        lambda state: "execute_fanout" if state["plan"]["sql"] else "synthesize_answer",
        ["execute_fanout", "synthesize_answer"],
    )
    g.add_edge("synthesize_answer", END)
    g.add_edge("emit_terminal_block", END)
    return g.compile()
