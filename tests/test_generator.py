import random
import statistics
from datetime import UTC, datetime, timedelta

import pytest

from agent_mesh.producer.generator import (
    CATEGORIES,
    PATTERNS,
    country_hopping,
    make_customers,
    normal_transaction,
    unusual_amount,
    velocity_burst,
)

START = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
CUSTOMERS = make_customers(50, seed=42)


@pytest.fixture
def rng():
    return random.Random(7)


@pytest.fixture
def customer():
    return CUSTOMERS[0]


def test_customer_base_is_deterministic_per_seed():
    assert make_customers(50, seed=42) == CUSTOMERS
    assert make_customers(50, seed=43) != CUSTOMERS


def test_normal_traffic_matches_the_customer_profile(customer, rng):
    txns = [normal_transaction(customer, START, rng) for _ in range(1000)]

    home_share = sum(t.country == customer.home_country for t in txns) / len(txns)
    assert home_share > 0.95
    # Normal travel never looks like country hopping.
    assert {t.country for t in txns} == {customer.home_country, customer.travel_country}
    assert all(t.device_id in customer.devices for t in txns)
    assert all(t.customer_id == customer.customer_id for t in txns)
    assert all(t.merchant in CATEGORIES[t.merchant_category].merchants for t in txns)


def test_velocity_burst_is_many_small_payments_within_a_minute(customer, rng):
    txns = velocity_burst(customer, START, rng)

    assert len(txns) >= 8
    assert txns[-1].timestamp - txns[0].timestamp <= timedelta(seconds=60)
    assert all(t.amount <= 25 for t in txns)
    # One fraudster device, never seen on this customer before.
    assert len({t.device_id for t in txns}) == 1
    assert txns[0].device_id not in customer.devices


def test_country_hopping_spans_distant_countries_within_minutes(customer, rng):
    txns = country_hopping(customer, START, rng)
    countries = {t.country for t in txns}

    assert len(countries) >= 3
    assert customer.home_country not in countries
    assert txns[-1].timestamp - txns[0].timestamp <= timedelta(minutes=5)


@pytest.mark.parametrize("customer", CUSTOMERS[:20], ids=lambda c: c.customer_id)
def test_unusual_amount_dwarfs_the_customers_normal_spend(customer, rng):
    median = statistics.median(normal_transaction(customer, START, rng).amount for _ in range(200))
    [txn] = unusual_amount(customer, START, rng)

    assert txn.amount >= 10 * median
    # Only the amount is suspicious: usual device, home country.
    assert txn.device_id == customer.devices[0]
    assert txn.country == customer.home_country


@pytest.mark.parametrize("name", sorted(PATTERNS))
def test_patterns_start_at_start_and_are_time_ordered(name, customer, rng):
    txns = PATTERNS[name](customer, START, rng)

    assert txns[0].timestamp == START
    assert [t.timestamp for t in txns] == sorted(t.timestamp for t in txns)
    assert all(t.customer_id == customer.customer_id for t in txns)
    assert len({t.transaction_id for t in txns}) == len(txns)
