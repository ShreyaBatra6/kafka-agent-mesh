"""Tools the investigator agent can call to look up a customer's history.

A tool's docstring is the prompt the LLM reads when deciding whether to call
it, so it says *when* to use the tool, not just what it does. Results are
compact text: cheaper in tokens than JSON and easy for a model to read.

Signals are computed here, deterministically. The LLM interprets them; it is
never asked to do set comparisons or arithmetic over raw rows itself.
"""

import statistics
from collections import Counter
from datetime import datetime, timedelta

from langchain_core.tools import BaseTool, tool

from agent_mesh.investigator.history import HistoryStore
from agent_mesh.schemas import Transaction
from agent_mesh.stats import percentile

# The profile's baseline excludes this recent period. Otherwise the suspicious
# activity itself becomes part of "normal": a fraudster's device used for a
# 7-payment burst would look like a third of the customer's device history.
RECENT = timedelta(minutes=15)


def make_tools(store: HistoryStore) -> list[BaseTool]:
    """Build the tools bound to one HistoryStore (a closure, so tests can pass their own)."""

    @tool
    def get_customer_profile(customer_id: str) -> str:
        """Compare a customer's last 15 minutes against their normal behaviour
        before that: typical and maximum amounts, countries, devices and merchant
        categories, plus any device or country that is NEW. Call this first to
        judge whether the alerted activity is out of character."""
        return build_profile(customer_id, store.recent(customer_id))

    @tool
    def get_recent_transactions(customer_id: str, limit: int = 20) -> str:
        """List a customer's most recent card transactions, oldest first: time
        (UTC), amount, merchant, category, country and device. Use it to see the
        exact sequence of events around the alert."""
        txns = store.recent(customer_id, limit=max(1, min(limit, 50)))
        if not txns:
            return f"No transactions on record for {customer_id}."
        return f"Last {len(txns)} transactions for {customer_id}:\n" + "\n".join(
            format_transaction(t) for t in txns
        )

    return [get_customer_profile, get_recent_transactions]


def format_transaction(t: Transaction) -> str:
    return (
        f"{t.timestamp:%Y-%m-%d %H:%M:%S} | {t.amount:9.2f} {t.currency} | "
        f"{t.merchant} ({t.merchant_category}) | {t.country} | {t.device_id}"
    )


def build_profile(customer_id: str, txns: list[Transaction]) -> str:
    if not txns:
        return f"No transactions on record for {customer_id}: a new or unknown customer."
    cutoff = txns[-1].timestamp - RECENT
    baseline = [t for t in txns if t.timestamp <= cutoff]
    recent = [t for t in txns if t.timestamp > cutoff]

    if baseline:
        amounts = sorted(t.amount for t in baseline)
        categories = Counter(t.merchant_category for t in baseline).most_common(4)
        lines = [
            f"Baseline for {customer_id}: {len(baseline)} transactions over the "
            f"{_duration(baseline[0].timestamp, cutoff)} before the last 15 minutes",
            f"- amounts: median {statistics.median(amounts):.2f}, "
            f"90th percentile {percentile(amounts, 90):.2f}, "
            f"max {amounts[-1]:.2f} EUR",
            f"- countries: {_shares(baseline, 'country')}",
            f"- devices: {_shares(baseline, 'device_id')}",
            "- categories: " + ", ".join(f"{c} {n}" for c, n in categories),
        ]
    else:
        lines = [f"No history for {customer_id} before the last 15 minutes: a new customer."]

    if recent:
        largest = max(t.amount for t in recent)
        total = sum(t.amount for t in recent)
        lines.append(
            f"Last 15 minutes: {len(recent)} transactions, total {total:.2f} EUR, "
            f"largest {largest:.2f} EUR"
        )
        if baseline:
            lines += [_new_values(baseline, recent, "device_id", "devices")]
            lines += [_new_values(baseline, recent, "country", "countries")]
            if largest > amounts[-1]:
                lines.append(
                    f"- largest amount is above anything in the baseline (max {amounts[-1]:.2f})"
                )
    return "\n".join(lines)


def _shares(txns: list[Transaction], field: str) -> str:
    counts = Counter(getattr(t, field) for t in txns)
    return ", ".join(f"{value} {100 * n / len(txns):.0f}%" for value, n in counts.most_common())


def _new_values(
    baseline: list[Transaction], recent: list[Transaction], field: str, label: str
) -> str:
    known = {getattr(t, field) for t in baseline}
    new = Counter(getattr(t, field) for t in recent if getattr(t, field) not in known)
    if not new:
        return f"- {label}: all seen before in the baseline"
    used = ", ".join(f"{value} ({n} transactions)" for value, n in new.items())
    return f"- NEW {label} never seen in the baseline: {used}"


def _duration(start: datetime, end: datetime) -> str:
    hours = (end - start).total_seconds() / 3600
    return f"{hours:.0f}h" if hours >= 2 else f"{hours * 60:.0f} min"
