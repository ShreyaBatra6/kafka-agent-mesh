"""Graph tests with scripted fake LLMs: they check the control flow (tool loop,
budget, event fields) without any network or model judgment involved."""

from datetime import UTC, datetime, timedelta

import pytest
from langchain_core.messages import AIMessage, ToolMessage
from pydantic import ValidationError

from agent_mesh.investigator.graph import MAX_TOOL_ROUNDS, Findings, Investigator, build_graph
from agent_mesh.investigator.history import HistoryStore
from agent_mesh.investigator.prompts import format_alert
from agent_mesh.investigator.tools import make_tools
from agent_mesh.schemas import Alert, RuleHit, RuleName, Transaction, derived_id

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
FINDINGS = Findings(risk_score=0.9, hypothesis="card testing", evidence=["7 txns in 40s"])


class ScriptedLLM:
    """Stands in for an LLM: returns canned replies in order and records what it
    was sent. A reply may be a callable, to build a fresh message per call."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.received = []

    def invoke(self, messages, *args, **kwargs):
        self.received.append(messages)
        reply = self.replies[0] if len(self.replies) == 1 else self.replies.pop(0)
        return reply() if callable(reply) else reply


def tool_call(name: str, n: int = 1) -> AIMessage:
    return AIMessage(
        "", tool_calls=[{"name": name, "args": {"customer_id": "cust_0001"}, "id": f"c{n}"}]
    )


def endless_tool_calls(name: str):
    # A real LLM returns a new message (new ID) every time. Reusing one object
    # would make LangGraph's add_messages *replace* it instead of appending.
    calls = iter(range(1, 1000))
    return lambda: tool_call(name, next(calls))


def make_alert() -> Alert:
    txns = [
        Transaction(
            transaction_id=f"t{i}",
            customer_id="cust_0001",
            merchant="ShopNest",
            merchant_category="online_retail",
            amount=5.0 + i,
            country="DE",
            device_id="dev_new",
            timestamp=T0 + timedelta(seconds=5 * i),
        )
        for i in range(7)
    ]
    return Alert(
        alert_id="alert-1",
        customer_id="cust_0001",
        trigger_transaction_id="t6",
        rule_hits=[RuleHit(rule=RuleName.VELOCITY_BURST, detail="7 transactions within 60s")],
        recent_transactions=txns,
        created_at=T0 + timedelta(seconds=31),
    )


@pytest.fixture
def store():
    store = HistoryStore()
    for t in make_alert().recent_transactions:
        store.add(t)
    return store


def investigator(agent, concluder, store) -> Investigator:
    return Investigator(build_graph(agent, concluder, make_tools(store)), model="fake/model")


def test_agent_uses_a_tool_then_concludes(store):
    agent = ScriptedLLM(tool_call("get_customer_profile"), AIMessage("Looks like card testing."))
    concluder = ScriptedLLM(FINDINGS)

    result = investigator(agent, concluder, store).investigate(make_alert())

    assert result.tools_used == ["get_customer_profile"]
    assert (result.risk_score, result.hypothesis) == (0.9, "card testing")
    # The tool really ran against the store, and its output reached the concluder.
    tool_results = [m for m in concluder.received[0] if isinstance(m, ToolMessage)]
    assert "Last 15 minutes: 7 transactions" in tool_results[0].content


def test_tool_budget_stops_an_agent_that_never_stops(store):
    agent = ScriptedLLM(endless_tool_calls("get_recent_transactions"))
    concluder = ScriptedLLM(FINDINGS)

    result = investigator(agent, concluder, store).investigate(make_alert())

    assert result.tools_used == ["get_recent_transactions"] * MAX_TOOL_ROUNDS
    # The unanswered tool request was dropped before concluding (APIs reject it).
    last_before_prompt = concluder.received[0][-2]
    assert isinstance(last_before_prompt, ToolMessage)


def test_unknown_tool_is_reported_back_not_crashed(store):
    agent = ScriptedLLM(tool_call("delete_customer"), AIMessage("ok"))
    concluder = ScriptedLLM(FINDINGS)

    investigator(agent, concluder, store).investigate(make_alert())

    [error] = [m for m in concluder.received[0] if isinstance(m, ToolMessage)]
    assert error.status == "error"


def test_investigation_fields_are_set_by_code_not_the_llm(store):
    agent = ScriptedLLM(AIMessage("No tools needed."))
    result = investigator(agent, ScriptedLLM(FINDINGS), store).investigate(make_alert())

    assert result.investigation_id == derived_id("investigation", "alert-1")  # deterministic
    assert result.alert == make_alert()  # parent embedded
    assert result.model == "fake/model"
    assert result.tools_used == []


def test_findings_reject_out_of_range_scores():
    with pytest.raises(ValidationError):
        Findings(risk_score=1.5, hypothesis="x", evidence=["y"])


def test_alert_prompt_contains_rules_and_transactions():
    text = format_alert(make_alert())
    assert "velocity_burst: 7 transactions within 60s" in text
    assert text.count("dev_new") == 7
