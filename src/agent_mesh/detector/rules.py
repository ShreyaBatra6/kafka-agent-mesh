"""Fraud rules as pure functions: (history, transaction, config) -> RuleHit | None.

`history` holds the customer's earlier transactions, oldest first, NOT
including `txn`. No Kafka, no clock, no state, so each rule is trivial to unit test.

Rules use event time (the transactions' own timestamps), never the wall clock.
Replaying old data gives the same result, and a slow consumer doesn't make a
burst look spread out.

The rules are tuned to catch almost everything (high recall). False positives
are expected; adding precision is the LLM agents' job downstream.
"""

import statistics
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta

from agent_mesh.schemas import RuleHit, RuleName, Transaction


@dataclass(frozen=True)
class RuleConfig:
    # Velocity: this many transactions (including the new one) inside the window.
    velocity_count: int = 7
    velocity_window: timedelta = timedelta(seconds=60)
    # Country hopping: this many distinct countries inside the window.
    country_count: int = 3
    country_window: timedelta = timedelta(minutes=10)
    # Unusual amount: above BOTH the floor and multiplier x the customer's median.
    amount_multiplier: float = 10.0
    amount_floor: float = 800.0
    amount_min_history: int = 5  # with fewer past transactions there's no baseline yet


Rule = Callable[[Sequence[Transaction], Transaction, RuleConfig], RuleHit | None]


def velocity_burst(
    history: Sequence[Transaction], txn: Transaction, cfg: RuleConfig
) -> RuleHit | None:
    since = txn.timestamp - cfg.velocity_window
    count = 1 + sum(1 for t in history if t.timestamp > since)
    if count < cfg.velocity_count:
        return None
    seconds = int(cfg.velocity_window.total_seconds())
    return RuleHit(
        rule=RuleName.VELOCITY_BURST,
        detail=f"{count} transactions within {seconds}s (threshold {cfg.velocity_count})",
    )


def country_hopping(
    history: Sequence[Transaction], txn: Transaction, cfg: RuleConfig
) -> RuleHit | None:
    since = txn.timestamp - cfg.country_window
    recent = [t for t in history if t.timestamp > since] + [txn]
    countries = list(dict.fromkeys(t.country for t in recent))  # unique, in time order
    if len(countries) < cfg.country_count:
        return None
    minutes = int(cfg.country_window.total_seconds() // 60)
    return RuleHit(
        rule=RuleName.COUNTRY_HOPPING,
        detail=f"{len(countries)} countries within {minutes} min: {' -> '.join(countries)}",
    )


def unusual_amount(
    history: Sequence[Transaction], txn: Transaction, cfg: RuleConfig
) -> RuleHit | None:
    if len(history) < cfg.amount_min_history:
        return None
    # Median, not mean: one earlier big purchase barely moves the median,
    # while it would inflate a mean and hide the next fraud.
    median = statistics.median(t.amount for t in history)
    if txn.amount <= max(cfg.amount_floor, cfg.amount_multiplier * median):
        return None
    return RuleHit(
        rule=RuleName.UNUSUAL_AMOUNT,
        detail=(
            f"amount {txn.amount:.2f} EUR is {txn.amount / median:.1f}x the customer's "
            f"median of {median:.2f} EUR over {len(history)} transactions"
        ),
    )


RULES: tuple[Rule, ...] = (velocity_burst, country_hopping, unusual_amount)
