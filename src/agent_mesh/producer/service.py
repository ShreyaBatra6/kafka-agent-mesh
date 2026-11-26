"""Producer service: streams card transactions into the `transactions` topic.

Two modes:
- run():    continuous normal traffic at PRODUCER_RATE, with fraud patterns
            started at random (PRODUCER_FRAUD_PROBABILITY).
- inject(): plays one chosen fraud pattern for one customer, then exits.
            Handy for demos while run() is going in another terminal.

Which transactions are fraud is only written to this process's log. It never
goes into Kafka, so downstream agents can't cheat by reading a label.
"""

import heapq
import itertools
import random
import time
from collections.abc import Iterable
from datetime import UTC, datetime

import structlog

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.kafka import Publisher
from agent_mesh.producer.generator import PATTERNS, make_customers, normal_transaction
from agent_mesh.schemas import Transaction
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

REPORT_EVERY_SECONDS = 10


class Schedule:
    """Holds future transactions and releases each one when its timestamp arrives.

    A fraud pattern is generated all at once (e.g. 10 payments over the next
    minute) but must reach Kafka in real time, mixed into normal traffic. A
    min-heap keyed on timestamp always has the next due transaction on top.
    """

    def __init__(self) -> None:
        self._heap: list[tuple[datetime, int, Transaction]] = []
        # Tie-breaker for equal timestamps, because Transactions can't be compared.
        self._counter = itertools.count()

    def add(self, txns: Iterable[Transaction]) -> None:
        for txn in txns:
            heapq.heappush(self._heap, (txn.timestamp, next(self._counter), txn))

    def pop_due(self, now: datetime) -> list[Transaction]:
        due = []
        while self._heap and self._heap[0][0] <= now:
            due.append(heapq.heappop(self._heap)[2])
        return due

    def __len__(self) -> int:
        return len(self._heap)


def send(publisher: Publisher, txn: Transaction) -> None:
    # Key = customer_id, so all of one customer's transactions go to the same
    # partition, in order. The detector's per-customer window relies on that.
    # Fire-and-forget while streaming (no per-message confirm): the source of
    # the pipeline has no input offset to protect. Leftovers are flushed on exit.
    publisher.publish(topics.TRANSACTIONS, txn, key=txn.customer_id)


def run(settings: Settings) -> None:
    customers = make_customers(settings.producer_customers, settings.producer_seed)
    # Unseeded on purpose: traffic differs on every run. Only the customer
    # base is fixed by the seed.
    rng = random.Random()
    producer = Publisher(settings, client_id="producer")
    schedule = Schedule()

    interval = 1.0 / settings.producer_rate
    next_tick = time.monotonic()
    last_report = next_tick
    sent = 0
    log.info(
        "streaming %.1f tx/s for %d customers to '%s' (Ctrl+C to stop)",
        settings.producer_rate,
        len(customers),
        topics.TRANSACTIONS,
    )
    stop = install_stop_handler()
    try:
        while not stop.is_set():
            now = datetime.now(UTC)
            send(producer, normal_transaction(rng.choice(customers), now, rng))
            sent += 1

            if rng.random() < settings.producer_fraud_probability:
                pattern, victim = rng.choice(sorted(PATTERNS)), rng.choice(customers)
                txns = PATTERNS[pattern](victim, now, rng)
                schedule.add(txns)
                log.warning(
                    "fraud injected",
                    pattern=pattern,
                    customer_id=victim.customer_id,
                    transactions=len(txns),
                )

            for txn in schedule.pop_due(now):
                send(producer, txn)
                sent += 1

            if time.monotonic() - last_report >= REPORT_EVERY_SECONDS:
                log.info("throughput", sent=sent, fraud_scheduled=len(schedule))
                last_report = time.monotonic()

            # Pace against a fixed timeline. Sleeping a flat `interval` would
            # drift, because each loop iteration also takes some time.
            next_tick += interval
            stop.wait(max(0.0, next_tick - time.monotonic()))
    finally:
        _flush(producer, sent)


def inject(settings: Settings, pattern: str, customer_id: str | None = None) -> None:
    customers = {
        c.customer_id: c
        for c in make_customers(settings.producer_customers, settings.producer_seed)
    }
    rng = random.Random()
    if customer_id is None:
        customer = rng.choice(list(customers.values()))
    elif customer_id in customers:
        customer = customers[customer_id]
    else:
        raise SystemExit(
            f"unknown customer {customer_id!r} (valid: cust_0000..cust_{len(customers) - 1:04d})"
        )

    txns = PATTERNS[pattern](customer, datetime.now(UTC), rng)
    span = (txns[-1].timestamp - txns[0].timestamp).total_seconds()
    log.warning(
        "fraud injected",
        pattern=pattern,
        customer_id=customer.customer_id,
        transactions=len(txns),
        over_s=round(span),
    )

    producer = Publisher(settings, client_id="producer-inject")
    sent = 0
    stop = install_stop_handler()
    try:
        for txn in txns:
            # Wait for each transaction's timestamp so it arrives in real time.
            if stop.wait(max(0.0, (txn.timestamp - datetime.now(UTC)).total_seconds())):
                break
            send(producer, txn)
            sent += 1
            log.info(
                "  %s %8.2f EUR  %s  %s  %s",
                txn.timestamp.strftime("%H:%M:%S"),
                txn.amount,
                txn.country,
                txn.device_id,
                txn.merchant,
            )
    finally:
        _flush(producer, sent)


def _flush(producer: Publisher, sent: int) -> None:
    # produce() only buffers locally, so without flush() any messages still
    # in the buffer would be lost when the process exits.
    undelivered = producer.close()
    if undelivered:
        log.error("messages not delivered", undelivered=undelivered)
    log.info("done", sent=sent - undelivered)
