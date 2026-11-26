from datetime import UTC, datetime

from agent_mesh.policy.graph import DecisionDraft, PolicyAgent, build_graph
from agent_mesh.policy.knowledge import PolicyChunk
from agent_mesh.policy.prompts import format_case, retrieval_query
from agent_mesh.schemas import (
    Alert,
    Investigation,
    RuleHit,
    RuleName,
    Transaction,
    Verdict,
    derived_id,
)

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
POLICIES = [
    PolicyChunk(
        "POL-002 §2", "POL-002", "Card testing and velocity abuse", "Required action", "BLOCK."
    ),
    PolicyChunk("POL-001 §2", "POL-001", "Fraud decision framework", "Risk bands", "Bands."),
]


def make_investigation(risk: float = 0.9) -> Investigation:
    txn = Transaction(
        transaction_id="t1",
        customer_id="cust_0001",
        merchant="ShopNest",
        merchant_category="online_retail",
        amount=5.0,
        country="DE",
        device_id="dev_new",
        timestamp=T0,
    )
    alert = Alert(
        alert_id="alert-1",
        customer_id="cust_0001",
        trigger_transaction_id="t1",
        rule_hits=[RuleHit(rule=RuleName.VELOCITY_BURST, detail="7 transactions within 60s")],
        recent_transactions=[txn],
        created_at=T0,
    )
    return Investigation(
        investigation_id="inv-1",
        alert_id="alert-1",
        customer_id="cust_0001",
        risk_score=risk,
        hypothesis="Card testing on a stolen card via a new device",
        evidence=["7 payments in 40s", "device dev_new never seen before"],
        tools_used=["get_customer_profile"],
        model="fake/investigator",
        alert=alert,
        created_at=T0,
    )


class FakeRetriever:
    def __init__(self):
        self.queries = []

    def __call__(self, query):
        self.queries.append(query)
        return POLICIES


class FakeDecider:
    def __init__(self, draft):
        self.draft, self.prompts = draft, []

    def invoke(self, messages, *args, **kwargs):
        self.prompts.append(messages[-1].content)
        return self.draft


def run(draft: DecisionDraft, risk: float = 0.9):
    retriever, decider = FakeRetriever(), FakeDecider(draft)
    agent = PolicyAgent(build_graph(retriever, decider), model="fake/policy")
    return agent.decide(make_investigation(risk)), retriever, decider


def test_decision_carries_verdict_citations_and_audit_chain():
    draft = DecisionDraft(
        verdict=Verdict.BLOCK, justification="Matches POL-002.", cited_sections=["POL-002 §2"]
    )
    decision, retriever, decider = run(draft)

    assert decision.verdict is Verdict.BLOCK
    assert decision.guardrails == []
    [citation] = decision.citations
    # Title/heading come from the retrieved section, not from the LLM.
    assert (citation.section_id, citation.heading) == ("POL-002 §2", "Required action")
    assert decision.decision_id == derived_id("decision", "inv-1")
    assert decision.investigation.alert.alert_id == "alert-1"  # full chain embedded
    # Retrieval used the investigator's findings; the prompt showed the sections.
    assert "Card testing on a stolen card" in retriever.queries[0]
    assert "[POL-002 §2]" in decider.prompts[0]


def test_guardrails_override_an_llm_that_breaks_policy():
    draft = DecisionDraft(
        verdict=Verdict.BLOCK, justification="Block it.", cited_sections=["POL-999 §1"]
    )
    decision, _, _ = run(draft, risk=0.5)

    assert decision.verdict is Verdict.REVIEW
    assert decision.citations == []
    assert len(decision.guardrails) == 2  # invented citation + no valid citation


def test_prompt_tells_the_model_which_verdicts_are_permitted():
    prompt = format_case(make_investigation(risk=0.55), POLICIES)
    assert "permitted verdicts at this risk: REVIEW)" in prompt
    assert "Investigator risk score: 0.55" in prompt


def test_retrieval_query_uses_rules_and_findings():
    query = retrieval_query(make_investigation())
    assert query.startswith("velocity burst.")
    assert "device dev_new never seen before" in query
