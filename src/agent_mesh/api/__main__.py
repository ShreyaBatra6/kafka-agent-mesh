"""CLI entry point: python -m agent_mesh.api  (docs at http://127.0.0.1:8000/docs)"""

import logging

import uvicorn

from agent_mesh import topics
from agent_mesh.api.app import create_app
from agent_mesh.api.kafka_probe import KafkaProbe
from agent_mesh.api.read_model import ReadModel
from agent_mesh.config import get_settings
from agent_mesh.log import setup_logging
from agent_mesh.topic_view import TopicView


def main() -> None:
    settings = get_settings()
    setup_logging(settings.log_level, settings.log_format, service="api")
    # The dashboard polls every few seconds; one access-log line per request
    # would drown out everything else.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)

    model = ReadModel()
    view = TopicView(
        settings,
        [topics.ALERTS, topics.DECISIONS, topics.DLQ],
        lambda msg: model.apply(msg.topic(), msg.value()),
        name="api-read-model",
    )
    app = create_app(model, KafkaProbe(settings), view)
    # log_config=None: keep our structured logging instead of uvicorn's own.
    uvicorn.run(app, host=settings.api_host, port=settings.api_port, log_config=None)


if __name__ == "__main__":
    main()
