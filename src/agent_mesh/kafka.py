"""Thin helpers around confluent-kafka so every service configures clients the same way.

confluent-kafka wraps librdkafka (C), the same client core used by most
production Kafka tooling. It's fast and supports everything this project
needs: the idempotent producer, manual offset commits and the admin API.
"""

import threading
from collections.abc import Callable

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from structlog.contextvars import bind_contextvars, clear_contextvars

from agent_mesh import topics
from agent_mesh.config import Settings
from agent_mesh.reliability import dead_letter, is_fatal
from agent_mesh.schemas import Event

log = structlog.get_logger(__name__)


class DeliveryError(Exception):
    """Output could not be delivered to Kafka. An infrastructure problem, not a
    bad message: the service stops without committing, so nothing is lost."""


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


class Publisher:
    """A producer that can confirm delivery.

    publish() is asynchronous: it only queues the message, and the broker's
    answer arrives later in a callback. confirm() blocks until everything
    published so far is acknowledged and raises DeliveryError if anything
    failed. Consumers call it before committing the input offset that caused
    the output; otherwise a crash could lose the output for good.
    """

    def __init__(self, settings: Settings, client_id: str) -> None:
        self._producer = make_producer(settings, client_id)
        self._failures: list[str] = []

    def publish(self, topic: str, event: Event, key: str) -> None:
        self.publish_raw(topic, event.model_dump_json().encode(), key)

    def publish_raw(self, topic: str, value: bytes, key: str | None) -> None:
        """Publish bytes as-is (the DLQ replay sends back exactly what failed)."""
        encoded_key = key.encode() if key is not None else None
        while True:
            try:
                self._producer.produce(
                    topic, key=encoded_key, value=value, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                # The local send queue is full (broker slow or unreachable).
                # Serve delivery callbacks to free space, then retry, rather
                # than dropping the message.
                log.warning("producer queue full, waiting for the broker")
                self._producer.poll(1.0)
        self._producer.poll(0)  # serve callbacks for earlier sends without blocking

    def confirm(self, timeout: float = 10.0) -> None:
        undelivered = self._producer.flush(timeout)
        failures, self._failures = self._failures, []
        if undelivered or failures:
            raise DeliveryError(f"{undelivered} undelivered; failures: {failures}")

    def close(self, timeout: float = 10.0) -> int:
        """Flush what's left; returns how many messages could not be delivered."""
        return self._producer.flush(timeout)

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self._failures.append(f"{msg.topic()}: {err}")
            log.error("delivery failed", topic=msg.topic(), error=str(err))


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
            # Manual commits: run_worker commits an offset only after the
            # message's output is delivered (at-least-once). Auto-commit runs
            # on a timer and can commit a message before it was processed, so
            # a crash in between would lose it.
            "enable.auto.commit": False,
            # Kafka checks two things: heartbeats from a background thread
            # (session.timeout.ms: "is the process alive?") and the time between
            # polls ("is it making progress?"). Retrying an LLM call with
            # backoff can take minutes, longer than the 5 min default, which
            # would get the consumer kicked out of its group mid-retry.
            "max.poll.interval.ms": 600_000,
        }
    )


def run_worker(
    consumer: Consumer,
    subscribe_to: list[str],
    handle: Callable[[Message], None],
    stop: threading.Event,
    *,
    publisher: Publisher,
    service: str,
) -> None:
    """The consume loop every service shares.

    For each message: `handle` processes it, publishes its output and confirms
    delivery; then its offset is committed. If handling fails, the message is
    published to the DLQ and committed: one bad message must not block its
    partition forever. Fatal errors (bad credentials, Kafka unreachable) stop
    the service without committing, so the message is reprocessed after a fix.
    """
    consumer.subscribe(subscribe_to, on_assign=_log_assigned, on_revoke=_log_revoked)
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
                log.error("consumer error", error=str(msg.error()))
                continue
            # Fresh log context per message. Handlers add their IDs with
            # bind_contextvars (not a `with` block), so the IDs are still bound
            # if handling fails and the "dead-lettered" line below is logged.
            clear_contextvars()
            bind_contextvars(topic=msg.topic(), partition=msg.partition(), offset=msg.offset())
            try:
                handle(msg)
            except Exception as exc:
                if is_fatal(exc) or isinstance(exc, DeliveryError):
                    log.critical("fatal error, stopping without committing", error=repr(exc))
                    raise
                letter = dead_letter(msg, service, exc)
                publisher.publish(topics.DLQ, letter, key=letter.original_key or "")
                publisher.confirm()
                log.error(
                    "dead-lettered",
                    error_type=letter.error_type,
                    attempts=letter.attempts,
                    error=letter.error_message[:300],
                )
            _commit(consumer, msg)
    finally:
        clear_contextvars()
        # Leaves the group, so the broker reassigns our partitions right away
        # instead of waiting for a session timeout.
        consumer.close()


def _commit(consumer: Consumer, msg: Message) -> None:
    # Synchronous: when this returns, the broker has stored the offset. At our
    # rates that's cheap; at high throughput you'd commit every N messages or
    # asynchronously, accepting more reprocessing after a crash.
    try:
        consumer.commit(message=msg, asynchronous=False)
    except KafkaException as exc:
        # E.g. our partitions were reassigned during a long LLM call. The new
        # owner will redeliver the message; idempotency makes that harmless.
        log.warning("offset commit failed, message will be redelivered", error=str(exc))


def _log_assigned(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info("assigned partitions: %s", _describe(partitions))


def _log_revoked(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
    log.info("revoked partitions: %s", _describe(partitions))


def _describe(partitions: list[TopicPartition]) -> str:
    return ", ".join(f"{p.topic}[{p.partition}]" for p in partitions) or "none"
