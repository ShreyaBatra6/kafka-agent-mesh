from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from agent_mesh.schemas import Alert, RuleHit, RuleName, Transaction


def make_txn(**overrides) -> Transaction:
    fields = {
        "transaction_id": "t-1",
        "customer_id": "cust_0001",
        "merchant": "FreshMart",
        "merchant_category": "grocery",
        "amount": 42.5,
        "country": "DE",
        "device_id": "dev_abc",
        "timestamp": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    }
    return Transaction(**(fields | overrides))


def test_json_round_trip():
    txn = make_txn()
    assert Transaction.model_validate_json(txn.model_dump_json()) == txn


def test_unknown_fields_are_ignored():
    # Tolerant reader: a newer producer may add fields we don't know yet.
    raw = make_txn().model_dump() | {"loyalty_points": 12}
    assert Transaction.model_validate(raw) == make_txn()


@pytest.mark.parametrize(
    "overrides",
    [
        {"amount": 0},
        {"amount": -5},
        {"country": "Germany"},
        {"timestamp": datetime(2026, 1, 1, 12, 0)},  # naive datetime, no timezone
    ],
)
def test_invalid_transactions_are_rejected(overrides):
    with pytest.raises(ValidationError):
        make_txn(**overrides)


def test_events_are_immutable():
    with pytest.raises(ValidationError):
        make_txn().amount = 1.0


def make_alert(**overrides) -> Alert:
    txn = make_txn()
    fields = {
        "alert_id": "a-1",
        "customer_id": txn.customer_id,
        "trigger_transaction_id": txn.transaction_id,
        "rule_hits": [RuleHit(rule=RuleName.VELOCITY_BURST, detail="7 transactions in 60s")],
        "recent_transactions": [txn],
        "created_at": datetime(2026, 1, 1, 12, 0, 1, tzinfo=UTC),
    }
    return Alert(**(fields | overrides))


def test_alert_round_trip_keeps_nested_transactions():
    alert = make_alert()
    restored = Alert.model_validate_json(alert.model_dump_json())
    assert restored == alert
    assert restored.rule_hits[0].rule is RuleName.VELOCITY_BURST


def test_alert_needs_at_least_one_rule_hit():
    with pytest.raises(ValidationError):
        make_alert(rule_hits=[])
