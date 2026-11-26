"""Customer history: the investigator's own read-only view of the `transactions` topic.

The agent's tools need a customer's history, but services may only talk through
Kafka, with no shared database. So the investigator builds its own view: a
TopicView reads `transactions` into memory, per customer. Every partition is
read (each instance needs every customer), from the beginning, with no commits
(the view is rebuilt on each start). See topic_view.py.
"""

import contextlib
import threading
from collections import defaultdict, deque

from confluent_kafka import Message
from pydantic import ValidationError

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.schemas import Transaction
from agent_mesh.topic_view import TopicView

MAX_PER_CUSTOMER = 100  # caps memory at (customers x 100) transactions


class HistoryStore:
    """Per-customer transaction history. Thread-safe: the view thread writes
    while the agent's tools read from the main thread."""

    def __init__(self, max_per_customer: int = MAX_PER_CUSTOMER) -> None:
        self._lock = threading.Lock()
        self._txns: defaultdict[str, deque[Transaction]] = defaultdict(
            lambda: deque(maxlen=max_per_customer)
        )

    def add(self, txn: Transaction) -> None:
        with self._lock:
            self._txns[txn.customer_id].append(txn)

    def recent(self, customer_id: str, limit: int = MAX_PER_CUSTOMER) -> list[Transaction]:
        """Up to `limit` most recent transactions, oldest first."""
        with self._lock:
            txns = self._txns.get(customer_id)
            return list(txns)[-limit:] if txns else []

    def stats(self) -> tuple[int, int]:
        with self._lock:
            return len(self._txns), sum(len(d) for d in self._txns.values())


def history_view(settings: Settings, store: HistoryStore) -> TopicView:
    def apply(msg: Message) -> None:
        # Invalid transactions are skipped silently: dead-lettering them is
        # the detector's job.
        with contextlib.suppress(ValidationError):
            store.add(Transaction.model_validate_json(msg.value()))

    return TopicView(settings, [topics.TRANSACTIONS], apply, name="investigator-history")
