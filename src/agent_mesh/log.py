"""Structured logging shared by every service.

Every log line is a set of fields: one JSON object per line (LOG_FORMAT=json,
for shipping to a log store and querying) or coloured key=value text
(LOG_FORMAT=console, for reading in a terminal).

Context: services bind IDs once per message (`bound_contextvars`), and every
line logged while handling that message carries them, including lines from
deep inside the retry or Kafka helpers. Searching all services' logs for one
alert_id therefore shows that alert's whole journey.

Our modules use structlog loggers; libraries use stdlib logging. Both go
through the same formatter, so the output is uniform.
"""

import logging
import sys

import structlog

NOISY_LIBRARIES = ("httpx", "httpx2", "huggingface_hub", "sentence_transformers", "chromadb")


def setup_logging(level: str, fmt: str = "json", service: str | None = None) -> None:
    # LLM output can contain any Unicode (e.g. U+202F narrow spaces). Windows
    # consoles default to cp1252, which can't encode those and makes logging
    # fail, so force UTF-8 and escape whatever the terminal still can't show.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")

    def add_service(_logger, _method, event: dict) -> dict:
        # A processor rather than a context variable: background threads (the
        # history view) don't inherit context variables, but should still say
        # which service they belong to.
        if service:
            event.setdefault("service", service)
        return event

    shared = [
        structlog.contextvars.merge_contextvars,  # IDs bound for the current message
        add_service,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.PositionalArgumentsFormatter(),  # log.info("x=%s", x) still works
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    renderer = (
        [structlog.processors.format_exc_info, structlog.processors.JSONRenderer()]
        if fmt == "json"
        else [
            structlog.dev.ConsoleRenderer(
                colors=sys.stderr.isatty(),
                # The default "rich" traceback prints every local variable, so
                # an exception inside the LLM client would print the API key.
                exception_formatter=structlog.dev.plain_traceback,
            )
        ]
    )
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            foreign_pre_chain=[*shared, structlog.stdlib.ExtraAdder()],  # library records
            processors=[structlog.stdlib.ProcessorFormatter.remove_processors_meta, *renderer],
        )
    )
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())
    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    # Libraries that log every HTTP request (LLM calls, Hugging Face model
    # checks) at INFO would drown out the services' own events.
    for name in NOISY_LIBRARIES:
        logging.getLogger(name).setLevel(logging.WARNING)
