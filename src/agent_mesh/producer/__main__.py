"""CLI entry point.

python -m agent_mesh.producer                    stream transactions (default)
python -m agent_mesh.producer inject PATTERN     play one fraud pattern, then exit
    [--customer cust_0042]
"""

import argparse

from agent_mesh.config import get_settings
from agent_mesh.log import setup_logging
from agent_mesh.producer import service
from agent_mesh.producer.generator import PATTERNS


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m agent_mesh.producer")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("run", help="stream transactions continuously (default)")
    inject = commands.add_parser("inject", help="play one fraud pattern, then exit")
    inject.add_argument("pattern", choices=sorted(PATTERNS))
    inject.add_argument("--customer", help="customer to target, e.g. cust_0042 (default: random)")
    args = parser.parse_args()

    settings = get_settings()
    setup_logging(settings.log_level, settings.log_format, service="producer")
    if args.command == "inject":
        service.inject(settings, args.pattern, args.customer)
    else:
        service.run(settings)


if __name__ == "__main__":
    main()
