from datetime import timedelta

import pytest
from fakes import FakeMessage
from tenacity import wait_none

from agent_mesh.reliability import (
    ProcessedStore,
    RetriesExhausted,
    call_with_retries,
    dead_letter,
    is_fatal,
)


class ApiError(Exception):
    """Shaped like provider SDK errors (groq, anthropic): carries status_code."""

    def __init__(self, status_code: int):
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


def flaky(failures: list[Exception], result="ok"):
    calls = []

    def fn():
        calls.append(1)
        if failures:
            raise failures.pop(0)
        return result

    return fn, calls


def test_transient_errors_are_retried_until_success():
    fn, calls = flaky([ApiError(429), TimeoutError("slow")])
    assert call_with_retries(fn, attempts=5, what="llm", wait=wait_none()) == "ok"
    assert len(calls) == 3


def test_gives_up_after_max_attempts_with_the_cause_attached():
    fn, calls = flaky([ApiError(503)] * 10)
    with pytest.raises(RetriesExhausted) as info:
        call_with_retries(fn, attempts=3, what="llm", wait=wait_none())
    assert len(calls) == 3
    assert info.value.attempts == 3
    assert info.value.cause.status_code == 503


@pytest.mark.parametrize("status", [401, 403, 404])
def test_configuration_errors_are_fatal_and_not_retried(status):
    fn, calls = flaky([ApiError(status)] * 10)
    with pytest.raises(ApiError):
        call_with_retries(fn, attempts=5, what="llm", wait=wait_none())
    assert len(calls) == 1
    assert is_fatal(ApiError(status))


def test_dead_letter_keeps_origin_error_and_raw_bytes():
    msg = FakeMessage(b'{"broken": \xff', key=b"cust_0042", offset=17)
    letter = dead_letter(msg, "investigator", RetriesExhausted(5, ApiError(429)))

    assert (letter.source_topic, letter.source_offset) == ("alerts", 17)
    assert (letter.failed_service, letter.error_type, letter.attempts) == (
        "investigator",
        "ApiError",
        5,
    )
    assert letter.original_key == "cust_0042"
    assert letter.original_value.startswith('{"broken": ')  # invalid bytes survive as text


def test_poison_message_is_dead_lettered_after_one_attempt():
    letter = dead_letter(FakeMessage(b"not json"), "detector", ValueError("bad"))
    assert (letter.error_type, letter.attempts) == ("ValueError", 1)


def test_processed_ids_survive_a_restart(tmp_path):
    path = tmp_path / "processed.sqlite3"
    store = ProcessedStore(path)
    store.add("alert-1")
    store.add("alert-1")  # adding twice is harmless
    store.close()

    reopened = ProcessedStore(path)  # e.g. the service restarted after a crash
    assert reopened.seen("alert-1")
    assert not reopened.seen("alert-2")


def test_entries_older_than_retention_are_pruned(tmp_path):
    path = tmp_path / "processed.sqlite3"
    ProcessedStore(path).add("alert-1")
    assert not ProcessedStore(path, retention=timedelta(0)).seen("alert-1")
