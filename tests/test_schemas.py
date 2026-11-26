from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from agent_mesh.schemas import Transaction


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
