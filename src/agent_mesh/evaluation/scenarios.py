"""Labelled evaluation scenarios. Ground truth lives only here, never in Kafka.

Each scenario gets its own customer (prefix `eval`), a 72 h baseline of normal
history published back-dated, then its transactions in real time.

- fraud: the three fraud patterns the producer can inject.
- hard negatives: legitimate behaviour that deliberately trips a rule. These
  are what make precision meaningful: normal traffic rarely alerts at all, so
  the real test is whether the agents clear legitimate alerts.
    shopping_spree         quick purchases at familiar merchants on the usual
                           device (velocity rule; policy says REVIEW, POL-002 §3)
    returning_big_spender  a big purchase, but the customer recently made an even
                           bigger one (amount rule; policy says ALLOW, POL-004 §3)
- normal: everyday purchases; should not alert at all.
"""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

from agent_mesh.producer.generator import (
    PATTERNS,
    Customer,
    _transaction,
    _typical_amount_for,
    make_customers,
    normal_transaction,
)
from agent_mesh.schemas import Transaction

FRAUD_KINDS = ("velocity_burst", "country_hopping", "unusual_amount")
HARD_NEGATIVE_KINDS = ("shopping_spree", "returning_big_spender")
HISTORY = timedelta(hours=72)
HISTORY_EVERY = timedelta(hours=3)


@dataclass(frozen=True)
class Scenario:
    scenario_id: str
    label: Literal["fraud", "legit"]
    kind: str
    customer_id: str
    history: list[Transaction]  # back-dated baseline, published first
    transactions: list[Transaction]  # the scenario itself, released in real time


def shopping_spree(customer: Customer, start: datetime, rng: random.Random) -> list[Transaction]:
    """Legitimate burst: several quick purchases at favourite merchants, usual
    device, home country (a market stall, a ticket sale, splitting a bill)."""
    txns, at = [], start
    for _ in range(rng.randint(7, 9)):
        category = rng.choice(customer.favourite_categories)
        txns.append(
            _transaction(
                customer,
                at=at,
                category=category,
                amount=_typical_amount_for(category, customer, rng),
                country=customer.home_country,
                device_id=customer.devices[0],
                rng=rng,
            )
        )
        at += timedelta(seconds=rng.uniform(3, 6))
    return txns


def returning_big_spender(
    customer: Customer, start: datetime, rng: random.Random
) -> tuple[Transaction, list[Transaction]]:
    """Legitimate large purchase: an even bigger one two days ago is part of the
    customer's history. Returns (that earlier purchase, [today's purchase])."""
    amount = round(max(900.0, customer.typical_amount * rng.uniform(15, 25)), 2)
    category = rng.choice(("electronics", "travel"))

    def purchase(at: datetime, value: float) -> Transaction:
        return _transaction(
            customer,
            at=at,
            category=category,
            amount=value,
            country=customer.home_country,
            device_id=customer.devices[0],
            rng=rng,
        )

    earlier = purchase(start - timedelta(days=2), round(amount * rng.uniform(1.1, 1.3), 2))
    return earlier, [purchase(start, amount)]


def build_scenarios(
    *,
    per_fraud_kind: int,
    per_negative_kind: int,
    normal: int,
    start: datetime,
    spacing: timedelta,
    run_id: str = "run",
    seed: int = 2026,
) -> list[Scenario]:
    """Scenarios interleaved by kind and spaced `spacing` apart, so the agents
    see a realistic trickle rather than one burst.

    Customer IDs include `run_id` (eval_<run>_0000): reusing IDs across runs
    would hit the detector's cooldown from the previous run and mix two runs'
    baselines in the investigator's history.
    """
    rng = random.Random(seed)
    kinds = [k for _ in range(per_fraud_kind) for k in FRAUD_KINDS]
    kinds += [k for _ in range(per_negative_kind) for k in HARD_NEGATIVE_KINDS]
    kinds += ["normal"] * normal
    rng.shuffle(kinds)
    customers = make_customers(len(kinds), seed, prefix=f"eval_{run_id}")

    scenarios = []
    for i, (kind, customer) in enumerate(zip(kinds, customers, strict=True)):
        at = start + i * spacing
        history = [
            normal_transaction(customer, at - HISTORY + n * HISTORY_EVERY, rng)
            for n in range(HISTORY // HISTORY_EVERY)
        ]
        if kind in FRAUD_KINDS:
            label, txns = "fraud", PATTERNS[kind](customer, at, rng)
        elif kind == "shopping_spree":
            label, txns = "legit", shopping_spree(customer, at, rng)
        elif kind == "returning_big_spender":
            earlier, txns = returning_big_spender(customer, at, rng)
            label, history = "legit", sorted([*history, earlier], key=lambda t: t.timestamp)
        else:
            label = "legit"
            txns = [
                normal_transaction(customer, at + timedelta(seconds=20 * n), rng) for n in range(3)
            ]
        scenarios.append(Scenario(f"S{i:02d}", label, kind, customer.customer_id, history, txns))
    return scenarios
