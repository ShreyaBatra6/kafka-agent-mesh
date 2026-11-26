"""CLI entry point: python -m agent_mesh.detector"""

from agent_mesh.config import get_settings
from agent_mesh.detector import service
from agent_mesh.log import setup_logging


def main() -> None:
    settings = get_settings()
    setup_logging(settings.log_level, settings.log_format, service="detector")
    service.run(settings)


if __name__ == "__main__":
    main()
