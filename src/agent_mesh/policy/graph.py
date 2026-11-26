"""The policy agent as a LangGraph workflow:

    START -> retrieve -> decide -> guard -> END

- retrieve: semantic search over the policies (plus pinned framework sections).
- decide:   one LLM call with structured output -> DecisionDraft.
- guard:    deterministic guardrails bound the draft (see guardrails.py).

A *workflow*, not an agent: unlike the investigator, the steps here are known
in advance, so letting the model choose them would only add unpredictability.
LangGraph still gives explicit typed state and nodes that can be tested one by
one, and makes it easy to add a loop later (e.g. retry `decide` when its
citations are invalid).
"""

from collections.abc import Callable
from datetime import UTC, datetime
from typing import TypedDict

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.runnables import Runnable
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from pydantic import BaseModel, Field

from agent_mesh.config import Settings
from agent_mesh.llm import STRUCTURED_OUTPUT, describe
from agent_mesh.policy.guardrails import Guarded, apply_guardrails
from agent_mesh.policy.knowledge import PolicyChunk, PolicyStore
from agent_mesh.policy.prompts import SYSTEM_PROMPT, format_case, retrieval_query
from agent_mesh.schemas import Decision, Investigation, PolicyCitation, Verdict, derived_id

Retriever = Callable[[str], list[PolicyChunk]]


# Sent to the model as the JSON schema: docstring and descriptions are instructions.
class DecisionDraft(BaseModel):
    """Your decision on the investigated alert."""

    verdict: Verdict
    justification: str = Field(
        description="2-4 sentences applying the cited policy sections to this case's evidence"
    )
    cited_sections: list[str] = Field(
        min_length=1,
        max_length=4,
        description="IDs of the policy sections relied on, exactly as shown, e.g. 'POL-002 §2'",
    )


class PolicyState(TypedDict):
    investigation: Investigation
    policies: list[PolicyChunk]
    draft: DecisionDraft | None
    guarded: Guarded | None


def build_graph(retrieve: Retriever, decider: Runnable) -> CompiledStateGraph:
    """`retrieve` searches the policies; `decider` is the LLM with structured
    output. Both are injected, so tests can use fakes."""

    def retrieve_node(state: PolicyState) -> dict:
        return {"policies": retrieve(retrieval_query(state["investigation"]))}

    def decide_node(state: PolicyState) -> dict:
        prompt = format_case(state["investigation"], state["policies"])
        return {"draft": decider.invoke([SystemMessage(SYSTEM_PROMPT), HumanMessage(prompt)])}

    def guard_node(state: PolicyState) -> dict:
        draft = state["draft"]
        guarded = apply_guardrails(
            draft.verdict,
            draft.cited_sections,
            retrieved={p.id for p in state["policies"]},
            risk=state["investigation"].risk_score,
        )
        return {"guarded": guarded}

    graph = StateGraph(PolicyState)
    graph.add_node("retrieve", retrieve_node)
    graph.add_node("decide", decide_node)
    graph.add_node("guard", guard_node)
    graph.add_edge(START, "retrieve")
    graph.add_edge("retrieve", "decide")
    graph.add_edge("decide", "guard")
    graph.add_edge("guard", END)
    return graph.compile()


class PolicyAgent:
    """Runs the workflow for one investigation and builds the Decision event."""

    def __init__(self, graph: CompiledStateGraph, model: str) -> None:
        self._graph = graph
        self._model = model

    @classmethod
    def from_llm(cls, llm: BaseChatModel, store: PolicyStore, settings: Settings) -> "PolicyAgent":
        decider = llm.with_structured_output(
            DecisionDraft, **STRUCTURED_OUTPUT[settings.llm_provider]
        )
        return cls(build_graph(store.search, decider), model=describe(settings))

    def decide(self, investigation: Investigation) -> Decision:
        state = self._graph.invoke(
            {"investigation": investigation, "policies": [], "draft": None, "guarded": None}
        )
        sections = {p.id: p for p in state["policies"]}
        guarded: Guarded = state["guarded"]
        return Decision(
            decision_id=derived_id("decision", investigation.investigation_id),
            alert_id=investigation.alert_id,
            customer_id=investigation.customer_id,
            verdict=guarded.verdict,
            justification=state["draft"].justification,
            citations=[
                PolicyCitation(section_id=s, title=sections[s].title, heading=sections[s].heading)
                for s in guarded.cited
            ],
            guardrails=guarded.notes,
            model=self._model,
            investigation=investigation,
            created_at=datetime.now(UTC),
        )
