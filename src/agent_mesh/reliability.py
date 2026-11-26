"""Reliability building blocks shared by the consumer services.

Delivery semantics, end to end:
- Kafka delivers at least once: after a crash, every message since the last
  committed offset is delivered again.
- Offsets are committed only after a message's output has been delivered
  (kafka.run_worker), so nothing is lost, but a message may be processed twice.
- Processing is idempotent: each consumer records the IDs it has finished
  (ProcessedStore) and skips repeats. IDs are deterministic (derived_id), so
  even a repeat that slips through yields the *same* output ID, which the
  next consumer skips.
At-least-once delivery + idempotent consumers = effectively-once processing.

Error handling:
- Poison message (invalid JSON/schema): straight to the DLQ, retrying can't help.
- Transient error (rate limit, timeout, 5xx, malformed LLM output): retry
  with exponential backoff and jitter, then the DLQ.
- Fatal error (bad credentials, unknown model): stop the service. It would
  fail every message, so dead-lettering would just move the whole stream to
  the DLQ. Nothing is committed; messages are reprocessed after the fix.
"""

import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import structlog
from confluent_kafka import Message
from pydantic import ValidationError
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential_jitter
from tenacity.wait import wait_base

from agent_mesh.schemas import DeadLetter, Event

log = structlog.get_logger(__name__)

T = TypeVar("T")
E = TypeVar("E", bound=Event)

DATA_DIR = Path("data")
# 401/403: bad credentials. 404: the model doesn't exist. Configuration
# problems that hit every message the same way.
FATAL_STATUS_CODES = {401, 403, 404}


class PoisonMessage(Exception):
    """The message itself is invalid, so no retry can help. Goes straight to the DLQ."""


def parse_event(msg: Message, model: type[E]) -> E:
    """Deserialise a message, turning schema failures into PoisonMessage."""
    try:
        return model.model_validate_json(msg.value())
    except ValidationError as exc:
        raise PoisonMessage(f"not a valid {model.__name__}: {exc.errors()[0]['msg']}") from exc


class RetriesExhausted(Exception):
    def __init__(self, attempts: int, cause: BaseException) -> None:
        super().__init__(f"gave up after {attempts} attempts: {cause!r}")
        self.attempts = attempts
        self.cause = cause


def is_fatal(exc: BaseException) -> bool:
    return getattr(exc, "status_code", None) in FATAL_STATUS_CODES


def call_with_retries(
    fn: Callable[[], T], *, attempts: int, what: str, wait: wait_base | None = None
) -> T:
    """Call `fn`, retrying transient failures with exponential backoff.

    Waits ~4, 8, 16, 32 s (capped at 60 s) between attempts, which spans the
    one-minute window that per-minute rate limits reset on. Random jitter
    spreads the retries of many consumers out, so they don't all hit a
    recovering provider at the same moment (a "thundering herd").
    """
    retrying = Retrying(
        stop=stop_after_attempt(attempts),
        wait=wait or wait_exponential_jitter(initial=4, max=60, jitter=2),
        retry=retry_if_exception(lambda exc: not is_fatal(exc)),
        before_sleep=lambda state: log.warning(
            "retrying after error",
            what=what,
            attempt=state.attempt_number,
            max_attempts=attempts,
            wait_s=round(state.next_action.sleep, 1),
            error=repr(state.outcome.exception())[:300],
        ),
        reraise=True,
    )
    try:
        return retrying(fn)
    except Exception as exc:
        if is_fatal(exc):
            raise
        raise RetriesExhausted(attempts, exc) from exc


def dead_letter(msg: Message, service: str, exc: BaseException) -> DeadLetter:
    cause = exc.cause if isinstance(exc, RetriesExhausted) else exc
    key, value = msg.key(), msg.value()
    return DeadLetter(
        source_topic=msg.topic(),
        source_partition=msg.partition(),
        source_offset=msg.offset(),
        failed_service=service,
        error_type=type(cause).__name__,
        error_message=str(cause)[:1000],
        attempts=exc.attempts if isinstance(exc, RetriesExhausted) else 1,
        original_key=key.decode(errors="replace") if key is not None else None,
        original_value=value.decode(errors="replace") if value is not None else "",
        failed_at=datetime.now(UTC),
    )


class ProcessedStore:
    """Durable record of the message IDs a service has finished, in SQLite.

    It must survive restarts, because a restart is exactly when Kafka
    redelivers: an in-memory set would be empty at that moment. SQLite is in
    the standard library, a single file, and transactional. Entries older than
    topic retention are pruned, since Kafka can't redeliver a deleted message.
    """

    def __init__(self, path: Path, retention: timedelta = timedelta(days=7)) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(path)
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS processed (id TEXT PRIMARY KEY, processed_at TEXT NOT NULL)"
        )
        cutoff = (datetime.now(UTC) - retention).isoformat()
        self._db.execute("DELETE FROM processed WHERE processed_at < ?", (cutoff,))
        self._db.commit()

    @classmethod
    def for_service(cls, service: str) -> "ProcessedStore":
        return cls(DATA_DIR / f"processed-{service}.sqlite3")

    def seen(self, message_id: str) -> bool:
        row = self._db.execute("SELECT 1 FROM processed WHERE id = ?", (message_id,)).fetchone()
        return row is not None

    def add(self, message_id: str) -> None:
        self._db.execute(
            "INSERT OR IGNORE INTO processed VALUES (?, ?)",
            (message_id, datetime.now(UTC).isoformat()),
        )
        self._db.commit()

    def close(self) -> None:
        self._db.close()
