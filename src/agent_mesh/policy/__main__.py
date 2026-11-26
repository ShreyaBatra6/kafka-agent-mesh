"""CLI entry point.

python -m agent_mesh.policy           consume investigations, publish decisions (default)
python -m agent_mesh.policy ingest    (re)build the policy index from policies/*.md
"""

import argparse

import structlog

from agent_mesh.config import get_settings
from agent_mesh.log import setup_logging


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m agent_mesh.policy")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("run", help="consume investigations, publish decisions (default)")
    commands.add_parser("ingest", help="(re)build the policy index from policies/*.md")
    args = parser.parse_args()

    settings = get_settings()
    setup_logging(settings.log_level, settings.log_format, service="policy")
    if args.command == "ingest":
        from agent_mesh.policy.knowledge import CHROMA_PATH, POLICY_DIR, ingest

        count = ingest()
        structlog.get_logger(__name__).info(
            "indexed %d policy sections from %s into %s", count, POLICY_DIR, CHROMA_PATH
        )
    else:
        from agent_mesh.policy import service

        service.run(settings)


if __name__ == "__main__":
    main()
