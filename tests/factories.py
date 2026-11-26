"""Builders for realistic event chains (transaction -> alert -> investigation -> decision)."""

from datetime import UTC, datetime, timedelta

from agent_mesh.schemas import (
    Alert,
    DeadLetter,
    Decision,
    Investigation,
    PolicyCitation,
    RuleHit,
    RuleName,
    Transaction,
    Verdict,
    derived_id,
)

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def make_alert(n: int, at: datetime = T0) -> Alert:
    txn = Transaction(
        transaction_id=f"t{n}",
        customer_id=f"cust_{n:04d}",
        merchant="ShopNest",
        merchant_category="online_retail",
        amount=9.99,
        country="DE",
        device_id="dev_new",
        timestamp=at,
    )
    return Alert(
        alert_id=derived_id("alert", txn.transaction_id),
        customer_id=txn.customer_id,
        trigger_transaction_id=txn.transaction_id,
        rule_hits=[RuleHit(rule=RuleName.VELOCITY_BURST, detail="7 transactions within 60s")],
        recent_transactions=[txn],
        created_at=at + timedelta(seconds=0.1),
    )


def make_decision(
    alert: Alert, verdict: Verdict, risk: float = 0.9, after_s: float = 3.0
) -> Decision:
    investigation = Investigation(
        investigation_id=derived_id("investigation", alert.alert_id),
        alert_id=alert.alert_id,
        customer_id=alert.customer_id,
        risk_score=risk,
        hypothesis="Card testing on a stolen card",
        evidence=["7 payments in 40s", "device never seen before"],
        tools_used=["get_customer_profile"],
        model="groq/test-model",
        alert=alert,
        created_at=alert.created_at + timedelta(seconds=1),
    )
    return Decision(
        decision_id=derived_id("decision", investigation.investigation_id),
        alert_id=alert.alert_id,
        customer_id=alert.customer_id,
        verdict=verdict,
        justification="Matches POL-002 §2.",
        citations=[
            PolicyCitation(section_id="POL-002 §2", title="Card testing", heading="Required action")
        ],
        guardrails=[],
        model="groq/test-model",
        investigation=investigation,
        created_at=alert.recent_transactions[-1].timestamp + timedelta(seconds=after_s),
    )


def make_dead_letter(service: str = "investigator", error: str = "ConnectError") -> DeadLetter:
    return DeadLetter(
        source_topic="alerts",
        source_partition=0,
        source_offset=0,
        failed_service=service,
        error_type=error,
        error_message="refused",
        attempts=5,
        original_key="cust_0001",
        original_value="{}",
        failed_at=T0,
    )
