from datetime import UTC, datetime

from agent_mesh.dlq import should_replay, summarize
from agent_mesh.schemas import DeadLetter


def letter(service: str, error: str, offset: int) -> DeadLetter:
    return DeadLetter(
        source_topic="alerts",
        source_partition=1,
        source_offset=offset,
        failed_service=service,
        error_type=error,
        error_message="Connection refused",
        attempts=5,
        original_key="cust_0001",
        original_value="{}",
        failed_at=datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    )


def test_summary_counts_by_service_and_error_and_shows_recent():
    letters = [letter("investigator", "ConnectError", i) for i in range(3)]
    letters.append(letter("detector", "PoisonMessage", 9))
    text = summarize(letters, recent=2)

    assert text.startswith("4 dead letters")
    assert "investigator  ConnectError                3" in text
    assert "detector      PoisonMessage               1" in text
    assert "alerts[1]@9  PoisonMessage after 5 attempt(s)" in text


def test_empty_dlq():
    assert summarize([]) == "DLQ is empty."


def test_poison_messages_are_never_replayed():
    # Replaying invalid bytes can only produce another dead letter; an early
    # version of the tool looped one poison message ~300,000 times.
    assert not should_replay(letter("detector", "PoisonMessage", 1))
    assert should_replay(letter("investigator", "ConnectError", 2))
    assert should_replay(letter("investigator", "RateLimitError", 3))
