"""API tests: a pre-filled ReadModel and a fake probe, no Kafka needed."""

from datetime import timedelta

import pytest
from factories import T0, make_alert, make_dead_letter, make_decision
from fastapi.testclient import TestClient

from agent_mesh import topics
from agent_mesh.api.app import create_app
from agent_mesh.api.kafka_probe import GroupLag
from agent_mesh.api.read_model import ReadModel
from agent_mesh.schemas import Verdict


class FakeProbe:
    def __init__(self, reachable=True):
        self._reachable = reachable

    def reachable(self):
        return self._reachable

    def topic_sizes(self, names):
        return {name: 10 for name in names}

    def consumer_lag(self):
        return [GroupLag(group="investigator", topic="alerts", lag=3, members=0, state="empty")]


class FakeView:
    def __init__(self, caught_up, alive=True):
        self.caught_up, self.alive = caught_up, alive

    def start(self):
        pass

    def stop(self):
        pass


@pytest.fixture
def model():
    model = ReadModel()
    alerts = [make_alert(n) for n in range(3)]
    for alert in alerts:
        model.apply(topics.ALERTS, alert.model_dump_json().encode())
    model.add_decision(make_decision(alerts[0], Verdict.BLOCK, after_s=2.0))
    model.add_decision(make_decision(alerts[1], Verdict.REVIEW, risk=0.5, after_s=4.0))
    model.add_dead_letter(make_dead_letter())
    return model


def client(model, probe=None, view=None):
    return TestClient(create_app(model, probe or FakeProbe(), view))


@pytest.mark.parametrize(
    ("kafka", "view", "code", "status"),
    [
        (True, FakeView(caught_up=True), 200, "ok"),
        (True, FakeView(caught_up=False), 503, "starting"),  # still loading: not ready
        (False, FakeView(caught_up=True), 503, "unavailable"),
    ],
)
def test_health_is_readiness(model, kafka, view, code, status):
    response = client(model, FakeProbe(reachable=kafka), view).get("/health")
    assert (response.status_code, response.json()["status"]) == (code, status)


def test_decisions_newest_first_with_explanations(model):
    body = client(model).get("/decisions").json()

    assert [d["verdict"] for d in body] == ["REVIEW", "BLOCK"]
    block = body[1]
    assert block["hypothesis"] == "Card testing on a stolen card"
    assert block["citations"][0]["section_id"] == "POL-002 §2"
    assert block["rules"] == ["velocity_burst"]
    assert block["latency_s"] == 2.0


def test_decisions_can_be_filtered_by_verdict(model):
    body = client(model).get("/decisions", params={"verdict": "BLOCK"}).json()
    assert [d["verdict"] for d in body] == ["BLOCK"]


def test_lists_are_in_time_order_not_arrival_order():
    # Events from different partitions arrive interleaved.
    model = ReadModel()
    late, early = make_alert(1, at=T0 + timedelta(minutes=5)), make_alert(2, at=T0)
    model.add_alert(late)
    model.add_alert(early)
    model.add_decision(make_decision(late, Verdict.BLOCK))
    model.add_decision(make_decision(early, Verdict.ALLOW))
    body = client(model)

    assert [a["customer_id"] for a in body.get("/alerts").json()] == ["cust_0001", "cust_0002"]
    assert [d["verdict"] for d in body.get("/decisions").json()] == ["BLOCK", "ALLOW"]


def test_alerts_show_pipeline_status(model):
    body = client(model).get("/alerts").json()
    status = {a["customer_id"]: (a["status"], a["verdict"]) for a in body}

    assert status["cust_0000"] == ("decided", "BLOCK")
    assert status["cust_0002"] == ("pending", None)


def test_stats_combine_read_model_and_kafka(model):
    body = client(model).get("/stats").json()

    assert body["alerts"] == 3
    assert body["pending_alerts"] == 1
    assert body["decisions"] == {"BLOCK": 1, "REVIEW": 1, "ALLOW": 0}
    assert body["dead_letters_by_cause"] == {"investigator: ConnectError": 1}
    assert body["latency"]["p50_s"] == 3.0
    assert body["consumer_lag"][0]["lag"] == 3
    assert body["topic_messages"]["transactions"] == 10


def test_duplicate_events_are_not_double_counted(model):
    alert = make_alert(0)
    model.apply(topics.ALERTS, alert.model_dump_json().encode())  # redelivered
    model.add_decision(make_decision(alert, Verdict.BLOCK, after_s=2.0))  # redelivered

    body = client(model).get("/stats").json()
    assert body["alerts"] == 3
    assert body["decisions"]["BLOCK"] == 1
    assert body["latency"]["samples"] == 2


def test_limits_are_validated(model):
    assert client(model).get("/decisions", params={"limit": 0}).status_code == 422
