"""The API's read model: alerts, decisions and dead letters, built from Kafka.

CQRS: the agents write events to Kafka; the API never writes, it only queries
its own view, which a TopicView keeps in sync and rebuilds on every start.
- Idempotent: events are stored by their (deterministic) ID, so a duplicate
  delivery overwrites the same entry and is never double-counted.
- Bounded: keeps the latest MAX_ITEMS for listing, plus running totals.
"""

import statistics
import threading
from collections import Counter, OrderedDict, deque
from typing import Literal

from pydantic import AwareDatetime, BaseModel

from agent_mesh import topics
from agent_mesh.schemas import Alert, DeadLetter, Decision, PolicyCitation, Verdict
from agent_mesh.stats import percentile

MAX_ITEMS = 500
LATENCY_SAMPLES = 1000


class AlertSummary(BaseModel):
    alert_id: str
    customer_id: str
    rules: list[str]
    detail: str
    created_at: AwareDatetime
    status: Literal["pending", "decided"]
    verdict: Verdict | None


class DecisionSummary(BaseModel):
    """A decision flattened with its explanation chain, for display."""

    decision_id: str
    alert_id: str
    customer_id: str
    verdict: Verdict
    risk_score: float
    rules: list[str]
    hypothesis: str
    evidence: list[str]
    justification: str
    citations: list[PolicyCitation]
    guardrails: list[str]
    tools_used: list[str]
    models: dict[str, str]  # which model investigated and which decided
    created_at: AwareDatetime
    latency_s: float  # trigger transaction's event time -> decision


class LatencyStats(BaseModel):
    p50_s: float
    p95_s: float
    samples: int


class Totals(BaseModel):
    alerts: int
    pending_alerts: int
    decisions: dict[str, int]  # by verdict
    dead_letters: int
    dead_letters_by_cause: dict[str, int]  # "service: ErrorType" -> count
    latency: LatencyStats | None


class ReadModel:
    """Thread-safe: the TopicView thread writes, request handlers read."""

    def __init__(self, max_items: int = MAX_ITEMS) -> None:
        self._lock = threading.Lock()
        self._max = max_items
        self._alerts: OrderedDict[str, Alert] = OrderedDict()
        self._decisions: OrderedDict[str, Decision] = OrderedDict()
        self._verdict_by_alert: dict[str, Verdict] = {}
        self._alert_ids: set[str] = set()
        self._dead_letters: deque[DeadLetter] = deque(maxlen=max_items)
        self._dead_by_cause: Counter[str] = Counter()
        self._latencies: deque[float] = deque(maxlen=LATENCY_SAMPLES)

    # --- write side (called by the TopicView thread) -----------------------

    def apply(self, topic: str, value: bytes) -> None:
        if topic == topics.ALERTS:
            self.add_alert(Alert.model_validate_json(value))
        elif topic == topics.DECISIONS:
            self.add_decision(Decision.model_validate_json(value))
        elif topic == topics.DLQ:
            self.add_dead_letter(DeadLetter.model_validate_json(value))

    def add_alert(self, alert: Alert) -> None:
        with self._lock:
            self._alert_ids.add(alert.alert_id)
            _put(self._alerts, alert.alert_id, alert, self._max)

    def add_decision(self, decision: Decision) -> None:
        with self._lock:
            if decision.decision_id not in self._decisions:  # duplicates change nothing
                self._latencies.append(_latency(decision))
            self._verdict_by_alert[decision.alert_id] = decision.verdict
            _put(self._decisions, decision.decision_id, decision, self._max)

    def add_dead_letter(self, letter: DeadLetter) -> None:
        with self._lock:
            self._dead_letters.append(letter)
            self._dead_by_cause[f"{letter.failed_service}: {letter.error_type}"] += 1

    # --- read side (called by request handlers) ----------------------------

    def alerts(self, limit: int) -> list[AlertSummary]:
        with self._lock:
            # Sorted by time, not arrival: events from different partitions
            # arrive interleaved, so arrival order is not chronological.
            newest = sorted(self._alerts.values(), key=lambda a: a.created_at, reverse=True)
            newest = newest[:limit]
            return [
                AlertSummary(
                    alert_id=a.alert_id,
                    customer_id=a.customer_id,
                    rules=[h.rule.value for h in a.rule_hits],
                    detail="; ".join(h.detail for h in a.rule_hits),
                    created_at=a.created_at,
                    status="decided" if a.alert_id in self._verdict_by_alert else "pending",
                    verdict=self._verdict_by_alert.get(a.alert_id),
                )
                for a in newest
            ]

    def decisions(self, limit: int, verdict: Verdict | None = None) -> list[DecisionSummary]:
        with self._lock:
            newest = sorted(self._decisions.values(), key=lambda d: d.created_at, reverse=True)
            matching = [d for d in newest if verdict in (None, d.verdict)]
            return [_summarize(d) for d in matching[:limit]]

    def dead_letters(self, limit: int) -> list[DeadLetter]:
        with self._lock:
            return list(self._dead_letters)[-limit:][::-1]

    def totals(self) -> Totals:
        with self._lock:
            verdicts = Counter(v.value for v in self._verdict_by_alert.values())
            latencies = sorted(self._latencies)
            return Totals(
                alerts=len(self._alert_ids),
                pending_alerts=len(self._alert_ids - self._verdict_by_alert.keys()),
                decisions={v.value: verdicts.get(v.value, 0) for v in Verdict},
                dead_letters=sum(self._dead_by_cause.values()),
                dead_letters_by_cause=dict(self._dead_by_cause.most_common()),
                latency=LatencyStats(
                    p50_s=round(statistics.median(latencies), 2),
                    p95_s=round(percentile(latencies, 95), 2),
                    samples=len(latencies),
                )
                if latencies
                else None,
            )


def _put(items: OrderedDict, key: str, value, max_items: int) -> None:
    items[key] = value
    items.move_to_end(key)
    while len(items) > max_items:
        items.popitem(last=False)


def _latency(decision: Decision) -> float:
    """Seconds from the triggering transaction's event time to the decision.
    Approximate: event time can precede the moment the payment entered Kafka
    (stage 8 measures from the Kafka record timestamp instead)."""
    alert = decision.investigation.alert
    trigger = next(
        (t for t in alert.recent_transactions if t.transaction_id == alert.trigger_transaction_id),
        alert.recent_transactions[-1],
    )
    return round((decision.created_at - trigger.timestamp).total_seconds(), 2)


def _summarize(d: Decision) -> DecisionSummary:
    inv = d.investigation
    return DecisionSummary(
        decision_id=d.decision_id,
        alert_id=d.alert_id,
        customer_id=d.customer_id,
        verdict=d.verdict,
        risk_score=inv.risk_score,
        rules=[h.rule.value for h in inv.alert.rule_hits],
        hypothesis=inv.hypothesis,
        evidence=inv.evidence,
        justification=d.justification,
        citations=d.citations,
        guardrails=d.guardrails,
        tools_used=inv.tools_used,
        models={"investigator": inv.model, "policy": d.model},
        created_at=d.created_at,
        latency_s=_latency(d),
    )
