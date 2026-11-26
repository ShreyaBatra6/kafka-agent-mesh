"""Detection engine: per-customer state plus the rules -> alerts.

Holds everything stateful about detection, and still no Kafka, so it can be
tested by feeding transactions in and checking the alerts that come out.

State lives in memory and is per customer. That is only correct because
transactions are keyed by customer_id: Kafka sends all of one customer's
transactions to the same partition, so exactly one detector instance sees
all of them, in order, even with several instances running.
"""

import uuid
from collections import defaultdict, deque
from datetime import UTC, datetime, timedelta

from agent_mesh.detector.rules import RULES, RuleConfig
from agent_mesh.schemas import Alert, RuleName, Transaction

# Per-customer history size: enough for a stable median and any burst,
# while memory stays capped at (customers x 30) transactions.
WINDOW_SIZE = 30
# After a rule fires for a customer, the same rule stays quiet for that
# customer for a while. Without this, one 12-payment burst would raise
# 6 alerts (payments 7..12), i.e. 6 LLM investigations of one incident.
# It must be at least as long as the longest rule window (country: 10 min),
# or the same evidence still in the window fires the rule a second time.
COOLDOWN = timedelta(minutes=10)


def alert_id_for(transaction_id: str) -> str:
    """Same transaction -> same alert_id, even after a crash and replay.

    A random uuid4 would give a replayed transaction a *new* ID, and no
    downstream deduplication could ever recognise it as a duplicate.
    """
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"kafka-agent-mesh/alert/{transaction_id}"))


class DetectionEngine:
    def __init__(self, cfg: RuleConfig | None = None) -> None:
        self.cfg = cfg or RuleConfig()
        self._windows: defaultdict[str, deque[Transaction]] = defaultdict(
            lambda: deque(maxlen=WINDOW_SIZE)
        )
        self._last_alert: dict[tuple[str, RuleName], datetime] = {}
        # Evidence attached to an alert: everything any rule could have looked at.
        self._recent_span = max(self.cfg.velocity_window, self.cfg.country_window)

    def process(self, txn: Transaction) -> Alert | None:
        window = self._windows[txn.customer_id]
        # Kafka delivers at least once, so the same transaction can arrive
        # twice. Counting it twice would inflate the velocity rule.
        if any(t.transaction_id == txn.transaction_id for t in window):
            return None

        history = list(window)
        window.append(txn)

        hits = [
            hit
            for rule in RULES
            if (hit := rule(history, txn, self.cfg)) is not None
            and not self._cooling_down(txn, hit.rule)
        ]
        if not hits:
            return None

        for hit in hits:
            self._last_alert[(txn.customer_id, hit.rule)] = txn.timestamp
        return Alert(
            alert_id=alert_id_for(txn.transaction_id),
            customer_id=txn.customer_id,
            trigger_transaction_id=txn.transaction_id,
            rule_hits=hits,
            recent_transactions=[
                t for t in window if t.timestamp > txn.timestamp - self._recent_span
            ],
            created_at=datetime.now(UTC),
        )

    def _cooling_down(self, txn: Transaction, rule: RuleName) -> bool:
        last = self._last_alert.get((txn.customer_id, rule))
        return last is not None and txn.timestamp - last < COOLDOWN
