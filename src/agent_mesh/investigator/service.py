"""Investigator service: alerts -> LangGraph agent -> investigations.

The only service that runs per alert with an LLM, so it's the slow stage of
the pipeline (seconds per message rather than microseconds).

Kafka note: if handling one message takes longer than `max.poll.interval.ms`
(default 5 min), the broker assumes this consumer died, removes it from the
group and hands its partitions to another instance. One investigation takes
seconds (a minute at most when the LLM provider throttles us), well within it.
"""

import time

import structlog
from confluent_kafka import Message
from pydantic import ValidationError

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.investigator.graph import Investigator
from agent_mesh.investigator.history import HistoryStore, HistoryView
from agent_mesh.kafka import make_consumer, make_producer, publish, run_worker
from agent_mesh.llm import describe, get_chat_model
from agent_mesh.schemas import Alert
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

GROUP_ID = "investigator"
HISTORY_CATCH_UP_TIMEOUT_SECONDS = 60


def run(settings: Settings) -> None:
    stop = install_stop_handler()
    store = HistoryStore()
    view = HistoryView(settings, store)
    view.start()
    log.info("loading customer history from '%s'...", topics.TRANSACTIONS)
    if not view.wait_until_caught_up(HISTORY_CATCH_UP_TIMEOUT_SECONDS):
        # Not fatal: alerts carry their own recent transactions, the profile
        # will just have a shorter baseline until the view catches up.
        log.warning(
            "history view not caught up after %ds, starting anyway",
            HISTORY_CATCH_UP_TIMEOUT_SECONDS,
        )

    investigator = Investigator.from_llm(get_chat_model(settings), store, settings)
    producer = make_producer(settings, client_id="investigator")
    consumer = make_consumer(settings, group_id=GROUP_ID, client_id="investigator")
    counts = {"investigated": 0, "failed": 0}

    def handle(msg: Message) -> None:
        try:
            alert = Alert.model_validate_json(msg.value())
        except ValidationError as exc:
            log.error(
                "skipping invalid alert at offset %d: %s", msg.offset(), exc.errors()[0]["msg"]
            )
            return

        started = time.perf_counter()
        try:
            investigation = investigator.investigate(alert)
        except Exception:
            # LLM down, rate-limited past the client's retries, or invalid
            # output. For now the alert is skipped; stage 6 adds retries with
            # backoff and a dead-letter topic so nothing is silently lost.
            counts["failed"] += 1
            log.exception(
                "investigation failed for %s (alert %s), skipped", alert.customer_id, alert.alert_id
            )
            return

        publish(producer, topics.INVESTIGATIONS, investigation, key=investigation.customer_id)
        counts["investigated"] += 1
        log.warning(
            "INVESTIGATED %s risk=%.2f in %.1fs tools=%s: %s",
            investigation.customer_id,
            investigation.risk_score,
            time.perf_counter() - started,
            ",".join(investigation.tools_used) or "none",
            investigation.hypothesis,
        )

    log.info("consuming '%s' as group '%s' with %s", topics.ALERTS, GROUP_ID, describe(settings))
    try:
        run_worker(consumer, [topics.ALERTS], handle, stop)
    finally:
        view.stop()
        producer.flush(10)
        log.info("stopped: investigated %(investigated)d, failed %(failed)d", counts)
