"""Thin helpers around confluent-kafka so every service configures clients the same way.

confluent-kafka wraps librdkafka (C), the same client core used by most
production Kafka tooling. It's fast and supports everything this project
needs: the idempotent producer, manual offset commits and the admin API.
"""

import logging

from confluent_kafka import KafkaError, Message, Producer

from agent_mesh.config import Settings
from agent_mesh.schemas import Event

log = logging.getLogger(__name__)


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
