"""FastAPI app: read-only endpoints over the read model and the Kafka probe.

`create_app` takes its dependencies as arguments, so tests pass a pre-filled
ReadModel and a fake probe and need no Kafka. Interactive docs: /docs.
"""

from contextlib import asynccontextmanager
from typing import Literal, Protocol

from fastapi import FastAPI, Query, Response
from pydantic import BaseModel

from agent_mesh import topics
from agent_mesh.api.kafka_probe import GroupLag
from agent_mesh.api.read_model import AlertSummary, DecisionSummary, ReadModel, Totals
from agent_mesh.schemas import DeadLetter, Verdict
from agent_mesh.topic_view import TopicView


class Probe(Protocol):
    def reachable(self) -> bool: ...
    def topic_sizes(self, names: list[str]) -> dict[str, int]: ...
    def consumer_lag(self) -> list[GroupLag]: ...


class Health(BaseModel):
    status: Literal["ok", "starting", "unavailable"]
    kafka: bool
    read_model_caught_up: bool


class Stats(Totals):
    topic_messages: dict[str, int]  # messages currently retained per topic
    consumer_lag: list[GroupLag]


def create_app(model: ReadModel, probe: Probe, view: TopicView | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if view is not None:
            view.start()
        yield
        if view is not None:
            view.stop()

    app = FastAPI(
        title="Kafka Agent Mesh API",
        description="Read-only view of alerts, agent decisions, the DLQ and consumer lag.",
        lifespan=lifespan,
    )

    @app.get("/health", response_model=Health)
    def health(response: Response) -> Health:
        """Readiness, not just liveness: 503 until the read model has caught up
        with Kafka, so a load balancer never routes to a half-loaded instance."""
        kafka_ok = probe.reachable()
        caught_up = view is None or (view.alive and view.caught_up)
        if kafka_ok and caught_up:
            status = "ok"
        elif kafka_ok and view is not None and view.alive:
            status = "starting"
        else:
            status = "unavailable"
        if status != "ok":
            response.status_code = 503
        return Health(status=status, kafka=kafka_ok, read_model_caught_up=caught_up)

    @app.get("/stats", response_model=Stats)
    def stats() -> Stats:
        return Stats(
            **model.totals().model_dump(),
            topic_messages=probe.topic_sizes(
                [topics.TRANSACTIONS, topics.ALERTS, topics.INVESTIGATIONS, topics.DECISIONS]
            ),
            consumer_lag=probe.consumer_lag(),
        )

    @app.get("/decisions", response_model=list[DecisionSummary])
    def decisions(
        limit: int = Query(50, ge=1, le=500), verdict: Verdict | None = None
    ) -> list[DecisionSummary]:
        """Newest first, each with its full explanation chain."""
        return model.decisions(limit, verdict)

    @app.get("/alerts", response_model=list[AlertSummary])
    def alerts(limit: int = Query(50, ge=1, le=500)) -> list[AlertSummary]:
        """Newest first, with status: pending (in the agents) or decided."""
        return model.alerts(limit)

    @app.get("/dlq", response_model=list[DeadLetter])
    def dlq(limit: int = Query(20, ge=1, le=500)) -> list[DeadLetter]:
        """Most recent dead letters."""
        return model.dead_letters(limit)

    return app
