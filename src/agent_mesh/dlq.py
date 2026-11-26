"""Dead-letter queue tools. A DLQ nobody can inspect or replay is just a graveyard.

    python -m agent_mesh.dlq           summarise what is in the DLQ
    python -m agent_mesh.dlq replay    re-publish dead letters to their source topics

Replay once the cause is fixed (e.g. the LLM provider is back). It sends the
original bytes back to the original topic, where they are processed normally.
Replay commits its own consumer-group offsets, so each dead letter is replayed
once; a message that fails again simply returns to the DLQ. Consumers are
idempotent, so replaying something that has since succeeded is harmless.
"""

import argparse
import uuid
from collections import Counter

from confluent_kafka import Consumer

from agent_mesh import topics
from agent_mesh.config import Settings, get_settings
from agent_mesh.kafka import Publisher, make_consumer
from agent_mesh.log import setup_logging
from agent_mesh.schemas import DeadLetter

IDLE_POLLS = 5  # stop reading after this many empty one-second polls


def read_letters(consumer: Consumer, on_letter=None) -> list[DeadLetter]:
    consumer.subscribe([topics.DLQ])
    letters, idle = [], 0
    while idle < IDLE_POLLS:
        msg = consumer.poll(1.0)
        if msg is None:
            idle += 1
            continue
        if msg.error():
            continue
        idle = 0
        letter = DeadLetter.model_validate_json(msg.value())
        letters.append(letter)
        if on_letter:
            on_letter(msg, letter)
    return letters


def summarize(letters: list[DeadLetter], recent: int = 5) -> str:
    if not letters:
        return "DLQ is empty."
    counts = Counter((d.failed_service, d.error_type) for d in letters)
    lines = [f"{len(letters)} dead letters", "", f"{'service':<14}{'error type':<28}count"]
    lines += [f"{svc:<14}{err:<28}{n}" for (svc, err), n in counts.most_common()]
    lines += ["", f"most recent {min(recent, len(letters))}:"]
    for d in letters[-recent:]:
        lines.append(
            f"  {d.failed_at:%Y-%m-%d %H:%M:%S}  {d.failed_service} <- "
            f"{d.source_topic}[{d.source_partition}]@{d.source_offset}  "
            f"{d.error_type} after {d.attempts} attempt(s): {d.error_message[:90]}"
        )
    return "\n".join(lines)


def show(settings: Settings) -> None:
    # A throwaway group that never commits: listing must not consume anything.
    group = f"dlq-viewer-{uuid.uuid4()}"
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    try:
        print(summarize(read_letters(consumer)))
    finally:
        consumer.close()


def replay(settings: Settings) -> None:
    consumer = make_consumer(settings, group_id="dlq-replay", client_id="dlq-replay")
    publisher = Publisher(settings, client_id="dlq-replay")
    replayed = Counter()

    def resend(msg, letter: DeadLetter) -> None:
        publisher.publish_raw(
            letter.source_topic, letter.original_value.encode(), letter.original_key
        )
        publisher.confirm()  # delivered before we mark this dead letter as replayed
        consumer.commit(message=msg, asynchronous=False)
        replayed[letter.source_topic] += 1

    try:
        read_letters(consumer, on_letter=resend)
    finally:
        consumer.close()
        publisher.close()
    total = sum(replayed.values())
    print(f"replayed {total} dead letters" + (f": {dict(replayed)}" if total else ""))


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m agent_mesh.dlq")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("show", help="summarise the DLQ (default)")
    commands.add_parser("replay", help="re-publish dead letters to their source topics")
    args = parser.parse_args()
    settings = get_settings()
    setup_logging(settings.log_level, "console", service="dlq")
    replay(settings) if args.command == "replay" else show(settings)


if __name__ == "__main__":
    main()
