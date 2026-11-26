"""Detector service: transactions -> rules -> alerts.

Runs on every transaction, so it must stay cheap: no LLM, no I/O besides
Kafka. Only the small fraction of transactions that trip a rule become alerts
and reach the (expensive) LLM agents.
"""

import time

import structlog
from confluent_kafka import Message
from pydantic import ValidationError

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.detector.engine import DetectionEngine
from agent_mesh.kafka import make_consumer, make_producer, publish, run_worker
from agent_mesh.schemas import Transaction
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

GROUP_ID = "detector"
REPORT_EVERY_SECONDS = 10


def run(settings: Settings) -> None:
    engine = DetectionEngine()
    producer = make_producer(settings, client_id="detector")
    consumer = make_consumer(settings, group_id=GROUP_ID, client_id="detector")
    stop = install_stop_handler()
    counts = {"transactions": 0, "alerts": 0, "invalid": 0}
    last_report = time.monotonic()

    def handle(msg: Message) -> None:
        nonlocal last_report
        try:
            txn = Transaction.model_validate_json(msg.value())
        except ValidationError as exc:
            # A "poison" message: retrying would fail forever, so skip it.
            # Stage 6 sends these to the dead-letter topic instead.
            counts["invalid"] += 1
            log.error(
                "skipping invalid message %s[%d]@%d: %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc.errors()[0]["msg"],
            )
            return

        counts["transactions"] += 1
        alert = engine.process(txn)
        if alert is not None:
            publish(producer, topics.ALERTS, alert, key=alert.customer_id)
            counts["alerts"] += 1
            log.warning(
                "ALERT %s %s: %s",
                alert.customer_id,
                "+".join(h.rule for h in alert.rule_hits),
                "; ".join(h.detail for h in alert.rule_hits),
            )

        if time.monotonic() - last_report >= REPORT_EVERY_SECONDS:
            log.info("processed %(transactions)d, alerts %(alerts)d, invalid %(invalid)d", counts)
            last_report = time.monotonic()

    log.info("consuming '%s' as group '%s' (Ctrl+C to stop)", topics.TRANSACTIONS, GROUP_ID)
    try:
        run_worker(consumer, [topics.TRANSACTIONS], handle, stop)
    finally:
        producer.flush(10)
        log.info("stopped: processed %(transactions)d, alerts %(alerts)d", counts)
