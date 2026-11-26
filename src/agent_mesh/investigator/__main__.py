"""CLI entry point: python -m agent_mesh.investigator"""

from agent_mesh.config import get_settings
from agent_mesh.investigator import service
from agent_mesh.log import setup_logging


def main() -> None:
    settings = get_settings()
    setup_logging(settings.log_level, settings.log_format, service="investigator")
    service.run(settings)


if __name__ == "__main__":
    main()
