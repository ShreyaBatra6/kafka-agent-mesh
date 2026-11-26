"""Policy service: investigations -> retrieve policy -> decide -> guardrails -> decisions.

Same reliability pattern as the investigator: invalid input -> DLQ, skip
investigation IDs already decided, retry the LLM with backoff, publish and
confirm before marking processed, commit last.
"""

import time
from collections import Counter

import structlog
from confluent_kafka import Message
from structlog.contextvars import bind_contextvars

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.kafka import Publisher, make_consumer, run_worker
from agent_mesh.llm import describe, get_chat_model
from agent_mesh.policy.graph import PolicyAgent
from agent_mesh.policy.knowledge import PolicyStore
from agent_mesh.reliability import ProcessedStore, call_with_retries, parse_event
from agent_mesh.schemas import Investigation
from agent_mesh.shutdown import install_stop_handler

log = structlog.get_logger(__name__)

SERVICE = "policy"


def run(settings: Settings) -> None:
    stop = install_stop_handler()
    log.info("loading policy index and embedding model")
    agent = PolicyAgent.from_llm(get_chat_model(settings), PolicyStore(), settings)
    processed = ProcessedStore.for_service(SERVICE)
    publisher = Publisher(settings, client_id=SERVICE)
    consumer = make_consumer(settings, group_id=SERVICE, client_id=SERVICE)
    counts: Counter[str] = Counter()

    def handle(msg: Message) -> None:
        investigation = parse_event(msg, Investigation)
        bind_contextvars(
            alert_id=investigation.alert_id,
            customer_id=investigation.customer_id,
            investigation_id=investigation.investigation_id,
        )
        if processed.seen(investigation.investigation_id):
            counts["duplicates"] += 1
            log.info("duplicate investigation skipped")
            return

        started = time.perf_counter()
        decision = call_with_retries(
            lambda: agent.decide(investigation),
            attempts=settings.llm_max_attempts,
            what="decision",
        )
        publisher.publish(topics.DECISIONS, decision, key=decision.customer_id)
        publisher.confirm()
        processed.add(investigation.investigation_id)
        counts[decision.verdict.value] += 1
        log.info(
            "decided",
            verdict=decision.verdict.value,
            risk=investigation.risk_score,
            duration_s=round(time.perf_counter() - started, 2),
            citations=[c.section_id for c in decision.citations],
            guardrails=decision.guardrails,
        )

    log.info("consuming", topic=topics.INVESTIGATIONS, group=SERVICE, model=describe(settings))
    try:
        run_worker(
            consumer, [topics.INVESTIGATIONS], handle, stop, publisher=publisher, service=SERVICE
        )
    finally:
        publisher.close()
        processed.close()
        log.info("stopped", **dict(counts))
