"""Policy service: investigations -> retrieve policy -> decide -> guardrails -> decisions."""

import time

import structlog
from confluent_kafka import Message
from pydantic import ValidationError

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.kafka import make_consumer, make_producer, publish, run_worker
from agent_mesh.llm import describe, get_chat_model
from agent_mesh.policy.graph import PolicyAgent
from agent_mesh.policy.knowledge import PolicyStore
from agent_mesh.schemas import Investigation
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

GROUP_ID = "policy"


def run(settings: Settings) -> None:
    stop = install_stop_handler()
    log.info("loading policy index and embedding model...")
    agent = PolicyAgent.from_llm(get_chat_model(settings), PolicyStore(), settings)
    producer = make_producer(settings, client_id="policy")
    consumer = make_consumer(settings, group_id=GROUP_ID, client_id="policy")
    counts = {"BLOCK": 0, "REVIEW": 0, "ALLOW": 0, "failed": 0}

    def handle(msg: Message) -> None:
        try:
            investigation = Investigation.model_validate_json(msg.value())
        except ValidationError as exc:
            log.error(
                "skipping invalid investigation at offset %d: %s",
                msg.offset(),
                exc.errors()[0]["msg"],
            )
            return

        started = time.perf_counter()
        try:
            decision = agent.decide(investigation)
        except Exception:
            # Skipped for now; stage 6 adds retries and the dead-letter topic.
            counts["failed"] += 1
            log.exception("decision failed for alert %s, skipped", investigation.alert_id)
            return

        publish(producer, topics.DECISIONS, decision, key=decision.customer_id)
        counts[decision.verdict] += 1
        log.warning(
            "DECISION %s %s (risk %.2f) in %.1fs citing %s%s",
            decision.customer_id,
            decision.verdict,
            investigation.risk_score,
            time.perf_counter() - started,
            ", ".join(c.section_id for c in decision.citations) or "nothing",
            f" | guardrails: {'; '.join(decision.guardrails)}" if decision.guardrails else "",
        )

    log.info(
        "consuming '%s' as group '%s' with %s", topics.INVESTIGATIONS, GROUP_ID, describe(settings)
    )
    try:
        run_worker(consumer, [topics.INVESTIGATIONS], handle, stop)
    finally:
        producer.flush(10)
        log.info("stopped: %s", counts)
