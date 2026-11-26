"""run_worker's delivery semantics, with fake Kafka clients."""

import threading

import pytest
from fakes import FakeConsumer, FakeMessage, FakePublisher

from agent_mesh.kafka import DeliveryError, run_worker
from agent_mesh.reliability import PoisonMessage, RetriesExhausted
from agent_mesh.schemas import DeadLetter


class ApiError(Exception):
    def __init__(self, status_code):
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


def run(messages, handle):
    stop = threading.Event()
    consumer, publisher = FakeConsumer(messages, stop), FakePublisher()
    run_worker(consumer, ["alerts"], handle, stop, publisher=publisher, service="investigator")
    return consumer, publisher


def dead_letters(publisher) -> list[DeadLetter]:
    return [event for topic, event, _ in publisher.published if topic == "dlq"]


def test_each_message_is_committed_after_it_is_handled():
    handled = []
    consumer, publisher = run(
        [FakeMessage(b"a", offset=0), FakeMessage(b"b", offset=1)], handled.append
    )

    assert len(handled) == 2
    assert consumer.committed == [0, 1]
    assert dead_letters(publisher) == []
    assert consumer.closed


def test_poison_message_is_dead_lettered_and_does_not_block_the_partition():
    def handle(msg):
        if msg.value() == b"poison":
            raise PoisonMessage("invalid JSON")

    msgs = [FakeMessage(b"poison", offset=0), FakeMessage(b"ok", offset=1)]
    consumer, publisher = run(msgs, handle)

    [letter] = dead_letters(publisher)
    assert (letter.source_offset, letter.error_type, letter.original_value) == (
        0,
        "PoisonMessage",
        "poison",
    )
    assert publisher.confirmed == 1  # the dead letter was confirmed before committing
    assert consumer.committed == [0, 1]  # both committed: the bad one doesn't block the next


def test_exhausted_retries_are_dead_lettered_with_the_attempt_count():
    def handle(msg):
        raise RetriesExhausted(5, ApiError(429))

    consumer, publisher = run([FakeMessage(b"x")], handle)

    [letter] = dead_letters(publisher)
    assert (letter.error_type, letter.attempts) == ("ApiError", 5)
    assert consumer.committed == [0]


@pytest.mark.parametrize("error", [ApiError(401), DeliveryError("broker down")])
def test_fatal_errors_stop_the_service_without_committing(error):
    def handle(msg):
        raise error

    stop = threading.Event()
    consumer, publisher = FakeConsumer([FakeMessage(b"x")], stop), FakePublisher()
    with pytest.raises(type(error)):
        run_worker(consumer, ["alerts"], handle, stop, publisher=publisher, service="investigator")

    assert consumer.committed == []  # redelivered after the fix
    assert dead_letters(publisher) == []  # not every message dumped into the DLQ
    assert consumer.closed
