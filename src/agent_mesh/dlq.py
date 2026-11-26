"""Dead-letter queue tools. A DLQ nobody can inspect or replay is just a graveyard.

    python -m agent_mesh.dlq           summarise what is in the DLQ
    python -m agent_mesh.dlq replay    re-publish dead letters to their source topics

Replay once the cause is fixed (e.g. the LLM provider is back). It sends the
original bytes back to the original topic, where they are processed normally.
Replay commits its own consumer-group offsets, so each dead letter is replayed
once; a message that fails again simply returns to the DLQ. Consumers are
idempotent, so replaying something that has since succeeded is harmless.

Two guards against replay loops (the first version of this tool cycled one
poison message between `transactions` and `dlq` ~300,000 times):
- Read only up to where the DLQ ended when we started. Dead letters added
  meanwhile, including ones the replay itself causes, wait for the next run.
- Never replay poison messages: invalid bytes fail the same way every time.
  They need a fix in the producer or the data, not another attempt.
"""

import argparse
import uuid
from collections import Counter

from confluent_kafka import Consumer, TopicPartition

from agent_mesh import topics
from agent_mesh.config import Settings, get_settings
from agent_mesh.kafka import Publisher, make_consumer
from agent_mesh.log import setup_logging
from agent_mesh.schemas import DeadLetter

IDLE_POLLS = 5  # give up waiting after this many empty one-second polls
NEVER_REPLAY = {"PoisonMessage"}


def should_replay(letter: DeadLetter) -> bool:
    return letter.error_type not in NEVER_REPLAY


def read_letters(consumer: Consumer, on_letter=None) -> list[DeadLetter]:
    """Read dead letters up to the end of the DLQ as it was when we started."""
    metadata = consumer.list_topics(topics.DLQ, timeout=10)
    end = {
        p: consumer.get_watermark_offsets(TopicPartition(topics.DLQ, p), timeout=10)[1]
        for p in metadata.topics[topics.DLQ].partitions
    }
    remaining = {p for p, offset in end.items() if offset > 0}
    consumer.subscribe([topics.DLQ])
    letters, idle = [], 0
    while remaining and idle < IDLE_POLLS:
        msg = consumer.poll(1.0)
        if msg is None:
            idle += 1
            continue
        if msg.error():
            continue
        idle = 0
        partition = msg.partition()
        if msg.offset() >= end[partition]:  # arrived after we started: not ours
            remaining.discard(partition)
            continue
        letter = DeadLetter.model_validate_json(msg.value())
        letters.append(letter)
        if on_letter:
            on_letter(msg, letter)
        if msg.offset() + 1 >= end[partition]:
            remaining.discard(partition)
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
    replayed: Counter[str] = Counter()
    skipped = 0

    def resend(msg, letter: DeadLetter) -> None:
        nonlocal skipped
        if should_replay(letter):
            publisher.publish_raw(
                letter.source_topic, letter.original_value.encode(), letter.original_key
            )
            publisher.confirm()  # delivered before we mark this dead letter as replayed
            replayed[letter.source_topic] += 1
        else:
            skipped += 1
        consumer.commit(message=msg, asynchronous=False)

    try:
        read_letters(consumer, on_letter=resend)
    finally:
        consumer.close()
        publisher.close()
    total = sum(replayed.values())
    print(f"replayed {total} dead letters" + (f": {dict(replayed)}" if total else ""))
    if skipped:
        print(f"skipped {skipped} poison messages (they need a data or code fix, not a replay)")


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
