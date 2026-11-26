"""TopicView: keep an in-memory read model in sync with whole Kafka topics.

Used by the investigator (customer history) and the API (alerts, decisions,
DLQ). A background thread:
- assign()s itself EVERY partition, with no consumer group: each instance
  needs all the data, so partitions must not be split between instances;
- starts from the beginning and never commits: Kafka is the source of truth,
  and the view is disposable and rebuilt on every start (bounded by retention);
- reports when it has caught up with the end offsets taken at start, so
  callers never serve a half-loaded view.
"""

import threading
from collections.abc import Callable

import structlog
from confluent_kafka import OFFSET_BEGINNING, Consumer, Message, TopicPartition

from agent_mesh.config import Settings

log = structlog.get_logger(__name__)


class TopicView:
    def __init__(
        self,
        settings: Settings,
        topic_names: list[str],
        on_message: Callable[[Message], None],
        name: str,
        from_end: bool = False,
    ) -> None:
        """from_end=True: only messages produced after start() (e.g. the
        evaluation collects just its own run). It is "caught up" as soon as it
        is positioned, so wait_until_caught_up() means "ready to listen"."""
        self._settings = settings
        self._topics = topic_names
        self._on_message = on_message
        self._name = name
        self._from_end = from_end
        self._stop = threading.Event()
        self._caught_up = threading.Event()
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def wait_until_caught_up(self, timeout: float) -> bool:
        """True once the view holds everything that was on the topics at startup."""
        return self._caught_up.wait(timeout)

    @property
    def caught_up(self) -> bool:
        return self._caught_up.is_set()

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                # Required by the client but unused: assign() never joins the
                # group and we never commit.
                "group.id": f"{self._name}-unused",
                "enable.auto.commit": False,
            }
        )
        try:
            partitions = [
                TopicPartition(topic, p, OFFSET_BEGINNING)
                for topic in self._topics
                for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions
            ]
            # Snapshot where each partition ends *now*. Once we've read up to
            # these offsets, the view is caught up and safe to serve.
            remaining: dict[tuple[str, int], int] = {}
            for tp in partitions:
                low, high = consumer.get_watermark_offsets(tp, timeout=10)
                if self._from_end:
                    tp.offset = high  # start after everything already there
                elif high > low:
                    remaining[(tp.topic, tp.partition)] = high
            consumer.assign(partitions)
            self._mark_if_caught_up(remaining)

            while not self._stop.is_set():
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    log.error("view consumer error", view=self._name, error=str(msg.error()))
                    continue
                try:
                    self._on_message(msg)
                except Exception:
                    # One unreadable record must not take the whole view down.
                    log.exception("view could not apply a message", view=self._name)
                key = (msg.topic(), msg.partition())
                if key in remaining and msg.offset() + 1 >= remaining[key]:
                    del remaining[key]
                    self._mark_if_caught_up(remaining)
        except Exception:
            log.exception("view crashed", view=self._name)
        finally:
            consumer.close()

    def _mark_if_caught_up(self, remaining: dict) -> None:
        if not remaining and not self._caught_up.is_set():
            log.info("view caught up", view=self._name, topics=self._topics)
            self._caught_up.set()
