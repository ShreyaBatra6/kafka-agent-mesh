"""Investigator service: alerts -> LangGraph agent -> investigations.

The only service that runs per alert with an LLM, so it's the slow stage of
the pipeline (seconds per message rather than microseconds).

Reliability, per alert:
1. Invalid alert -> PoisonMessage -> DLQ.
2. Already investigated (alert_id in the processed store) -> skip. This is
   what makes redelivery after a crash, or a replayed detector, cost nothing.
3. Investigate with retries and backoff; still failing -> DLQ.
4. Publish, confirm delivery, *then* mark the alert processed; run_worker
   commits the offset last. A crash between any two steps leads to a redo,
   never a loss, and redos are skipped or deduplicated downstream.
"""

import time

import structlog
from confluent_kafka import Message
from structlog.contextvars import bind_contextvars

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.investigator.graph import Investigator
from agent_mesh.investigator.history import HistoryStore, history_view
from agent_mesh.kafka import Publisher, make_consumer, run_worker
from agent_mesh.llm import describe, get_chat_model
from agent_mesh.reliability import ProcessedStore, call_with_retries, parse_event
from agent_mesh.schemas import Alert
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

SERVICE = "investigator"
HISTORY_CATCH_UP_TIMEOUT_SECONDS = 60


def run(settings: Settings) -> None:
    stop = install_stop_handler()
    store = HistoryStore()
    view = history_view(settings, store)
    view.start()
    log.info("loading customer history", topic=topics.TRANSACTIONS)
    if view.wait_until_caught_up(HISTORY_CATCH_UP_TIMEOUT_SECONDS):
        customers, txns = store.stats()
        log.info("customer history loaded", customers=customers, transactions=txns)
    else:
        # Not fatal: alerts carry their own recent transactions, the profile
        # will just have a shorter baseline until the view catches up.
        log.warning("history view not caught up, starting anyway")

    investigator = Investigator.from_llm(get_chat_model(settings), store, settings)
    processed = ProcessedStore.for_service(SERVICE)
    publisher = Publisher(settings, client_id=SERVICE)
    consumer = make_consumer(settings, group_id=SERVICE, client_id=SERVICE)
    counts = {"investigated": 0, "duplicates": 0}

    def handle(msg: Message) -> None:
        alert = parse_event(msg, Alert)
        bind_contextvars(alert_id=alert.alert_id, customer_id=alert.customer_id)
        if processed.seen(alert.alert_id):
            counts["duplicates"] += 1
            log.info("duplicate alert skipped")
            return

        started = time.perf_counter()
        investigation = call_with_retries(
            lambda: investigator.investigate(alert),
            attempts=settings.llm_max_attempts,
            what="investigation",
        )
        publisher.publish(topics.INVESTIGATIONS, investigation, key=investigation.customer_id)
        publisher.confirm()
        processed.add(alert.alert_id)
        counts["investigated"] += 1
        log.info(
            "investigated",
            risk=investigation.risk_score,
            duration_s=round(time.perf_counter() - started, 2),
            tools=investigation.tools_used,
            hypothesis=investigation.hypothesis,
        )

    log.info("consuming", topic=topics.ALERTS, group=SERVICE, model=describe(settings))
    try:
        run_worker(consumer, [topics.ALERTS], handle, stop, publisher=publisher, service=SERVICE)
    finally:
        view.stop()
        publisher.close()
        processed.close()
        log.info("stopped", **counts)
