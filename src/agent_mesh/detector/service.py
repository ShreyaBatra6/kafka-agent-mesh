"""Detector service: transactions -> rules -> alerts.

Runs on every transaction, so it must stay cheap: no LLM, no I/O besides
Kafka. Only the small fraction of transactions that trip a rule become alerts
and reach the (expensive) LLM agents.

Reliability: invalid transactions go to the DLQ; offsets are committed after
any alert is delivered (run_worker). No processed-ID store is needed here: the
engine already ignores a redelivered transaction it still holds in its window,
and alert IDs are derived from the transaction, so a duplicate alert that
slips through (e.g. after a restart) is skipped by the investigator.
"""

import time

import structlog
from confluent_kafka import Message
from structlog.contextvars import bind_contextvars

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.detector.engine import DetectionEngine
from agent_mesh.kafka import Publisher, make_consumer, run_worker
from agent_mesh.reliability import parse_event
from agent_mesh.schemas import Transaction
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

SERVICE = "detector"
REPORT_EVERY_SECONDS = 10


def run(settings: Settings) -> None:
    engine = DetectionEngine()
    publisher = Publisher(settings, client_id=SERVICE)
    consumer = make_consumer(settings, group_id=SERVICE, client_id=SERVICE)
    stop = install_stop_handler()
    counts = {"transactions": 0, "alerts": 0}
    last_report = time.monotonic()

    def handle(msg: Message) -> None:
        nonlocal last_report
        txn = parse_event(msg, Transaction)
        counts["transactions"] += 1
        alert = engine.process(txn)
        if alert is not None:
            bind_contextvars(alert_id=alert.alert_id, customer_id=alert.customer_id)
            publisher.publish(topics.ALERTS, alert, key=alert.customer_id)
            publisher.confirm()
            counts["alerts"] += 1
            log.info(
                "alert raised",
                rules=[h.rule.value for h in alert.rule_hits],
                detail="; ".join(h.detail for h in alert.rule_hits),
            )
        if time.monotonic() - last_report >= REPORT_EVERY_SECONDS:
            log.info("throughput", **counts)
            last_report = time.monotonic()

    log.info("consuming", topic=topics.TRANSACTIONS, group=SERVICE)
    try:
        run_worker(
            consumer, [topics.TRANSACTIONS], handle, stop, publisher=publisher, service=SERVICE
        )
    finally:
        publisher.close()
        log.info("stopped", **counts)
