"""The investigator agent as a LangGraph state graph.

    START -> investigate --(tool calls?)--> tools -> investigate -> ...
                  |
                  +--(done, or tool budget spent)--> conclude -> END

- investigate: the LLM, with tools bound, decides what to look up next, or stops.
- tools:       LangGraph's ToolNode runs the requested calls; results come back
               as ToolMessages (a failing tool returns its error as a message).
- conclude:    one more LLM call with structured output -> a validated Findings.

Two phases, because exploring with tools and filling a strict schema are
different jobs; separating them makes the output much more reliable,
especially on small local models. The tool budget bounds cost and latency.
"""

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage
from langchain_core.runnables import Runnable
from langchain_core.tools import BaseTool
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.prebuilt import ToolNode
from pydantic import BaseModel, Field

from agent_mesh.config import Settings
from agent_mesh.investigator.history import HistoryStore
from agent_mesh.investigator.prompts import CONCLUDE_PROMPT, SYSTEM_PROMPT, format_alert
from agent_mesh.investigator.tools import make_tools
from agent_mesh.llm import STRUCTURED_OUTPUT, describe
from agent_mesh.schemas import Alert, Investigation, derived_id

MAX_TOOL_ROUNDS = 3


# What the LLM must return. The docstring and field descriptions are sent to
# the model as part of the JSON schema, so they are written as instructions.
class Findings(BaseModel):
    """Your conclusion about the alert."""

    risk_score: float = Field(
        ge=0, le=1, description="0.0-0.3 likely legitimate, 0.3-0.7 unclear, 0.7-1.0 likely fraud"
    )
    hypothesis: str = Field(
        description="one sentence: the most likely explanation, e.g. 'card testing on a "
        "stolen card' or 'legitimate large purchase by a regular big spender'"
    )
    evidence: list[str] = Field(
        min_length=1,
        max_length=6,
        description="concrete facts from the data, with numbers, supporting the hypothesis",
    )


class InvestigationState(MessagesState):
    """Graph state. MessagesState provides `messages`, which nodes append to."""

    tool_rounds: int
    findings: Findings | None


def build_graph(
    agent: Runnable, concluder: Runnable, tools: Sequence[BaseTool]
) -> CompiledStateGraph:
    """`agent` is the LLM with tools bound; `concluder` is the LLM with
    structured output. Passed in rather than built here, so tests can swap in
    scripted fakes."""

    def investigate(state: InvestigationState) -> dict:
        reply = agent.invoke([SystemMessage(SYSTEM_PROMPT), *state["messages"]])
        rounds = state["tool_rounds"] + (1 if reply.tool_calls else 0)
        return {"messages": [reply], "tool_rounds": rounds}

    def next_step(state: InvestigationState) -> Literal["tools", "conclude"]:
        last = state["messages"][-1]
        if last.tool_calls and state["tool_rounds"] <= MAX_TOOL_ROUNDS:
            return "tools"
        return "conclude"

    def conclude(state: InvestigationState) -> dict:
        messages = state["messages"]
        # If the tool budget ran out, the last message is a tool request that
        # nobody answered. Chat APIs reject that history, so drop it.
        if getattr(messages[-1], "tool_calls", None):
            messages = messages[:-1]
        findings = concluder.invoke(
            [SystemMessage(SYSTEM_PROMPT), *messages, HumanMessage(CONCLUDE_PROMPT)]
        )
        return {"findings": findings}

    graph = StateGraph(InvestigationState)
    graph.add_node("investigate", investigate)
    graph.add_node("tools", ToolNode(tools))
    graph.add_node("conclude", conclude)
    graph.add_edge(START, "investigate")
    graph.add_conditional_edges("investigate", next_step)
    graph.add_edge("tools", "investigate")
    graph.add_edge("conclude", END)
    return graph.compile()


class Investigator:
    """Runs the graph for one alert and turns the result into an Investigation event."""

    def __init__(self, graph: CompiledStateGraph, model: str) -> None:
        self._graph = graph
        self._model = model

    @classmethod
    def from_llm(
        cls, llm: BaseChatModel, store: HistoryStore, settings: Settings
    ) -> "Investigator":
        tools = make_tools(store)
        concluder = llm.with_structured_output(Findings, **STRUCTURED_OUTPUT[settings.llm_provider])
        return cls(build_graph(llm.bind_tools(tools), concluder, tools), model=describe(settings))

    def investigate(self, alert: Alert) -> Investigation:
        state = self._graph.invoke(
            {"messages": [HumanMessage(format_alert(alert))], "tool_rounds": 0, "findings": None}
        )
        findings: Findings = state["findings"]
        return Investigation(
            investigation_id=derived_id("investigation", alert.alert_id),
            alert_id=alert.alert_id,
            customer_id=alert.customer_id,
            risk_score=findings.risk_score,
            hypothesis=findings.hypothesis,
            evidence=findings.evidence,
            # From the ToolMessages, so only calls that actually ran are counted.
            tools_used=[m.name for m in state["messages"] if isinstance(m, ToolMessage)],
            model=self._model,
            alert=alert,
            created_at=datetime.now(UTC),
        )
