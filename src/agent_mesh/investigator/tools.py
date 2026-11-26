"""Tools the investigator agent can call to look up a customer's history.

A tool's docstring is the prompt the LLM reads when deciding whether to call
it, so it says *when* to use the tool, not just what it does. Results are
compact text: cheaper in tokens than JSON and easy for a model to read.
"""

import statistics
from collections import Counter
from datetime import datetime

from langchain_core.tools import BaseTool, tool

from agent_mesh.investigator.history import HistoryStore
from agent_mesh.schemas import Transaction


def make_tools(store: HistoryStore) -> list[BaseTool]:
    """Build the tools bound to one HistoryStore (a closure, so tests can pass their own)."""

    @tool
    def get_customer_profile(customer_id: str) -> str:
        """Summarise a customer's normal behaviour: typical and maximum amounts,
        home country, every country and device used (with when each was first
        seen) and favourite merchant categories. Call this first to judge
        whether the alerted activity is out of character for this customer."""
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
        return f"No history on record for {customer_id}: a new or unknown customer."
    amounts = sorted(t.amount for t in txns)
    now = txns[-1].timestamp
    lines = [
        f"Profile of {customer_id} from {len(txns)} transactions "
        f"({_ago(txns[0].timestamp, now)} to now):",
        f"- amounts: median {statistics.median(amounts):.2f}, "
        f"90th percentile {amounts[int(0.9 * (len(amounts) - 1))]:.2f}, max {amounts[-1]:.2f} EUR",
        f"- countries: {_usage(txns, 'country', now)}",
        f"- devices: {_usage(txns, 'device_id', now)}",
        "- categories: "
        + ", ".join(
            f"{c} {n}" for c, n in Counter(t.merchant_category for t in txns).most_common(4)
        ),
    ]
    return "\n".join(lines)


def _usage(txns: list[Transaction], field: str, now: datetime) -> str:
    """'DE 95% (first seen 3h ago), BR 5% (first seen 40s ago)': the first-seen
    time is what exposes a brand-new device or country."""
    counts = Counter(getattr(t, field) for t in txns)
    first_seen: dict[str, datetime] = {}
    for t in txns:
        first_seen.setdefault(getattr(t, field), t.timestamp)
    return ", ".join(
        f"{value} {100 * n / len(txns):.0f}% (first seen {_ago(first_seen[value], now)})"
        for value, n in counts.most_common()
    )


def _ago(then: datetime, now: datetime) -> str:
    seconds = int((now - then).total_seconds())
    if seconds < 120:
        return f"{seconds}s ago"
    if seconds < 7200:
        return f"{seconds // 60}m ago"
    return f"{seconds // 3600}h ago"
