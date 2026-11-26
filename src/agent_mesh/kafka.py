"""Thin helpers around confluent-kafka so every service configures clients the same way.

confluent-kafka wraps librdkafka (C), the same client core used by most
production Kafka tooling. It's fast and supports everything this project
needs: the idempotent producer, manual offset commits and the admin API.
"""

import threading
from collections.abc import Callable

import structlog
from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition

from agent_mesh.config import Settings
from agent_mesh.schemas import Event

log = structlog.get_logger(__name__)


def make_producer(settings: Settings, client_id: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": client_id,  # identifies this client in broker logs and metrics
            # Idempotent producer: each message carries a producer ID and a
            # sequence number, so if a send is retried after a network blip,
            # the broker drops the duplicate instead of writing it twice.
            # It also forces acks=all: a send only counts as successful once
            # every in-sync replica has written it.
            "enable.idempotence": True,
            # Wait up to 10 ms to fill a batch: far fewer requests and much
            # higher throughput, for a latency cost nobody notices.
            "linger.ms": 10,
        }
    )


def publish(producer: Producer, topic: str, event: Event, key: str) -> None:
    """Queue `event` as JSON on `topic`, partitioned by `key`.

    Asynchronous: this returns before the broker has confirmed anything. The
    result arrives later in `_on_delivery`, which only runs inside
    producer.poll() or producer.flush().
    """
    value = event.model_dump_json().encode()
    while True:
        try:
            producer.produce(topic, key=key.encode(), value=value, on_delivery=_on_delivery)
            break
        except BufferError:
            # The local send queue is full (broker slow or unreachable). Block
            # briefly while serving delivery callbacks to free space, then
            # retry, rather than dropping the message.
            log.warning("producer queue full, waiting for the broker")
            producer.poll(1.0)
    producer.poll(0)  # serve callbacks for earlier sends without blocking


def _on_delivery(err: KafkaError | None, msg: Message) -> None:
    if err is not None:
        log.error("delivery failed: topic=%s key=%s error=%s", msg.topic(), msg.key(), err)


def make_consumer(settings: Settings, group_id: str, client_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            # Consumers sharing a group.id split the topic's partitions between
            # them (each partition has exactly one reader in the group). A
            # different group gets its own complete copy of the stream.
            "group.id": group_id,
            "client.id": client_id,
            # Only used when this group has no committed offset yet (its very
            # first run). "earliest" processes everything still retained;
            # "latest" would silently skip messages produced before that.
            "auto.offset.reset": "earliest",
            # Stages 3-5: the client commits offsets in the background every
            # 5 s. Simple, but a crash can lose messages (committed before they
            # were processed) or repeat them (processed, not yet committed).
            # Stage 6 switches to manual commits after successful processing.
            "enable.auto.commit": True,
        }
    )


def run_worker(
    consumer: Consumer,
    topics: list[str],
    handle: Callable[[Message], None],
    stop: threading.Event,
) -> None:
    """The consume loop every service shares: poll -> handle -> repeat, until stopped."""
    consumer.subscribe(topics, on_assign=_log_assigned, on_revoke=_log_revoked)
    try:
        while not stop.is_set():
            # Blocks for up to 1 s waiting for a message. The timeout is what
            # lets the loop notice `stop` promptly when the topic is quiet.
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                # Mostly transient (e.g. broker restarting); librdkafka
                # reconnects by itself, so log and keep polling.
                log.error("consumer error: %s", msg.error())
                continue
            handle(msg)
    finally:
        # Commits final offsets and leaves the group, so the broker reassigns
        # our partitions right away instead of waiting for a session timeout.
        consumer.close()


def _log_assigned(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info("assigned partitions: %s", _describe(partitions))


def _log_revoked(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info("revoked partitions: %s", _describe(partitions))


def _describe(partitions: list[TopicPartition]) -> str:
    return ", ".join(f"{p.topic}[{p.partition}]" for p in partitions) or "none"
