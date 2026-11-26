"""Customer history: the investigator's own read-only view of the `transactions` topic.

The agent's tools need a customer's history, but services may only talk through
Kafka, with no shared database. So the investigator builds its own view: a
background thread reads `transactions` into memory, per customer.

Two deliberate Kafka choices:
- assign() over ALL partitions instead of subscribe() with a group. A group
  would split partitions between investigator instances, but every instance
  needs every customer's history (an alert for any customer can land on it).
- Start from the beginning and never commit. Kafka is the source of truth; this
  view is disposable and rebuilt on every start (bounded by topic retention).
"""

import contextlib
import threading
from collections import defaultdict, deque

import structlog
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from pydantic import ValidationError

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.schemas import Transaction

log = structlog.get_logger(__name__)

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


class HistoryView:
    """Background thread that keeps a HistoryStore in sync with the topic."""

    def __init__(self, settings: Settings, store: HistoryStore) -> None:
        self._settings = settings
        self._store = store
        self._stop = threading.Event()
        self._caught_up = threading.Event()
        self._thread = threading.Thread(target=self._run, name="history-view", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def wait_until_caught_up(self, timeout: float) -> bool:
        """True once the view holds everything that was on the topic at startup."""
        return self._caught_up.wait(timeout)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                # Required by the client, but unused: assign() never joins the
                # group and we never commit.
                "group.id": "investigator-history",
                "enable.auto.commit": False,
            }
        )
        try:
            metadata = consumer.list_topics(topics.TRANSACTIONS, timeout=10)
            partitions = [
                TopicPartition(topics.TRANSACTIONS, p, OFFSET_BEGINNING)
                for p in metadata.topics[topics.TRANSACTIONS].partitions
            ]
            # Snapshot where each partition ends *right now*. Once we've read up
            # to these offsets, the view is caught up and safe to use.
            end_offsets: dict[int, int] = {}
            for tp in partitions:
                low, high = consumer.get_watermark_offsets(tp, timeout=10)
                if high > low:  # partition has data to load
                    end_offsets[tp.partition] = high
            consumer.assign(partitions)
            self._mark_caught_up_if_done(end_offsets)

            while not self._stop.is_set():
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    log.error("history consumer error: %s", msg.error())
                    continue
                # Invalid messages are skipped silently: reporting them is the detector's job.
                with contextlib.suppress(ValidationError):
                    self._store.add(Transaction.model_validate_json(msg.value()))
                if (
                    msg.partition() in end_offsets
                    and msg.offset() + 1 >= end_offsets[msg.partition()]
                ):
                    del end_offsets[msg.partition()]
                    self._mark_caught_up_if_done(end_offsets)
        except Exception:
            log.exception("history view crashed")
        finally:
            consumer.close()

    def _mark_caught_up_if_done(self, remaining: dict[int, int]) -> None:
        if not remaining and not self._caught_up.is_set():
            customers, txns = self._store.stats()
            log.info("history view caught up: %d transactions for %d customers", txns, customers)
            self._caught_up.set()
