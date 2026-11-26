"""Logging setup shared by every service (upgraded to structured JSON logs in stage 6)."""

import logging
import sys


def setup_logging(level: str) -> None:
    # LLM output can contain any Unicode (e.g. U+202F narrow spaces). Windows
    # consoles default to cp1252, which can't encode those and makes logging
    # fail, so force UTF-8 and escape whatever the terminal still can't show.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    # Libraries that log every HTTP request (LLM calls, Hugging Face model
    # checks) at INFO would drown out the services' own events.
    for noisy in ("httpx", "httpx2", "huggingface_hub", "sentence_transformers", "chromadb"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
