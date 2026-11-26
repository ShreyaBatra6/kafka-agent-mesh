"""Graceful shutdown: turn stop signals into a flag the main loop checks.

Services get stopped in different ways: Ctrl+C (SIGINT), `docker stop` or
Kubernetes (SIGTERM), Ctrl+Break on Windows (SIGBREAK). Rather than dying in
the middle of a step, the loop finishes what it's doing and then cleans up.
Producers flush buffered messages; consumers commit offsets and leave their
group, so their partitions are reassigned straight away instead of after a
session timeout.
"""

import signal
import threading

import structlog

log = structlog.get_logger(__name__)


def install_stop_handler() -> threading.Event:
    """Return an Event that gets set when the process is asked to stop.

    Use `stop.wait(seconds)` instead of `time.sleep(seconds)`: it returns
    straight away when a stop signal arrives.
    """
    stop = threading.Event()

    def handle(signum: int, _frame: object) -> None:
        log.info("received %s, shutting down", signal.Signals(signum).name)
        stop.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):  # SIGBREAK exists only on Windows
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), handle)
    return stop
