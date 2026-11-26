"""Fakes for Kafka clients, so reliability logic is tested without a broker."""


class FakeMessage:
    def __init__(
        self, value: bytes, key: bytes | None = b"cust_0001", offset: int = 0, topic="alerts"
    ):
        self._value, self._key, self._offset, self._topic = value, key, offset, topic

    def value(self):
        return self._value

    def key(self):
        return self._key

    def offset(self):
        return self._offset

    def partition(self):
        return 0

    def topic(self):
        return self._topic

    def error(self):
        return None


class FakeConsumer:
    """Serves the given messages, then sets `stop` so run_worker returns."""

    def __init__(self, messages, stop):
        self._messages, self._stop = list(messages), stop
        self.committed: list[int] = []
        self.closed = False

    def subscribe(self, topics, on_assign=None, on_revoke=None):
        pass

    def poll(self, timeout):
        if not self._messages:
            self._stop.set()
            return None
        return self._messages.pop(0)

    def commit(self, message, asynchronous=True):
        self.committed.append(message.offset())

    def close(self):
        self.closed = True


class FakePublisher:
    def __init__(self):
        self.published: list[tuple[str, object, str]] = []
        self.confirmed = 0

    def publish(self, topic, event, key):
        self.published.append((topic, event, key))

    def confirm(self, timeout=10.0):
        self.confirmed += 1

    def close(self):
        pass
