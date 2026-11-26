"""Run the end-to-end evaluation against the live pipeline.

    python -m agent_mesh.evaluation [--per-fraud-kind 4] [--per-negative-kind 4]
                                    [--normal 10] [--spacing 30] [--out eval/results.md]

Needs Kafka and the three agents running (make detector / investigator / policy).
1. Check each agent's consumer group has members (fail fast otherwise).
2. Start collecting alerts, decisions and dead letters from their *current
   end*, so only this run's events count.
3. Publish every scenario's back-dated baseline, then release the scenario
   transactions in real time, spaced out. Each transaction's Kafka record
   timestamp (the moment it entered the pipeline) is recorded for latency.
4. Wait until every evaluation alert is decided or dead-lettered.
5. Score against the ground truth and write a markdown report.
"""

import argparse
import json
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import structlog
from confluent_kafka import KafkaError, Message

from agent_mesh import topics
from agent_mesh.api.kafka_probe import KafkaProbe
from agent_mesh.config import Settings, get_settings
from agent_mesh.evaluation.metrics import Outcome, combine, render_markdown
from agent_mesh.evaluation.scenarios import Scenario, build_scenarios
from agent_mesh.kafka import make_producer
from agent_mesh.llm import describe
from agent_mesh.log import setup_logging
from agent_mesh.producer.service import Schedule
from agent_mesh.schemas import Alert, DeadLetter, Decision
from agent_mesh.shutdown import install_stop_handler
from agent_mesh.topic_view import TopicView

log = structlog.get_logger(__name__)

SETTLE_S = 20  # after the last transaction, how long new alerts may still appear
PROGRESS_EVERY_S = 15


@dataclass
class Collected:
    """Evaluation events seen on Kafka during the run (filled by the view thread)."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    alerts: dict[str, Alert] = field(default_factory=dict)
    decisions: dict[str, tuple[Decision, float]] = field(default_factory=dict)  # by alert_id
    dead: set[str] = field(default_factory=set)  # alert_ids that were dead-lettered

    def apply(self, msg: Message) -> None:
        key = (msg.key() or b"").decode()
        if not key.startswith("eval_"):
            return  # live traffic, not ours
        with self.lock:
            if msg.topic() == topics.ALERTS:
                alert = Alert.model_validate_json(msg.value())
                self.alerts[alert.alert_id] = alert
            elif msg.topic() == topics.DECISIONS:
                decision = Decision.model_validate_json(msg.value())
                self.decisions[decision.alert_id] = (decision, msg.timestamp()[1] / 1000)
            elif msg.topic() == topics.DLQ:
                letter = DeadLetter.model_validate_json(msg.value())
                alert_id = json.loads(letter.original_value or "{}").get("alert_id")
                if alert_id:
                    self.dead.add(alert_id)

    def pending(self) -> set[str]:
        with self.lock:
            return set(self.alerts) - set(self.decisions) - self.dead


def main() -> None:
    args = parse_args()
    settings = get_settings()
    setup_logging(settings.log_level, "console", service="evaluation")
    require_agents_running(settings)
    stop = install_stop_handler()

    started = datetime.now(UTC)
    scenarios = build_scenarios(
        per_fraud_kind=args.per_fraud_kind,
        per_negative_kind=args.per_negative_kind,
        normal=args.normal,
        start=started + timedelta(seconds=10),
        spacing=timedelta(seconds=args.spacing),
        run_id=started.strftime("%m%d%H%M"),
    )
    collected = Collected()
    view = TopicView(
        settings,
        [topics.ALERTS, topics.DECISIONS, topics.DLQ],
        collected.apply,
        "evaluation",
        from_end=True,
    )
    view.start()
    view.wait_until_caught_up(30)

    entered_kafka = publish(settings, scenarios, stop)  # transaction_id -> record timestamp (s)
    wait_for_decisions(collected, stop, timeout_s=args.timeout_minutes * 60)
    view.stop()

    outcomes, latency = evaluate(scenarios, collected, entered_kafka)
    info = {
        "date": started.strftime("%Y-%m-%d %H:%M UTC"),
        "models": describe(settings),
        "scenarios": f"{len(scenarios)} ({sum(s.label == 'fraud' for s in scenarios)} fraud)",
        "load": f"one scenario every {args.spacing} s",
        "alerts raised": str(len(collected.alerts)),
        "dead-lettered": str(len(collected.dead)),
        "latency": "from the trigger's Kafka record timestamp to the decision's",
    }
    report = render_markdown(info, outcomes, latency)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(report, encoding="utf-8")
    print("\n" + report)
    print(f"written to {args.out}")


def require_agents_running(settings: Settings) -> None:
    down = [g.group for g in KafkaProbe(settings).consumer_lag() if g.members == 0]
    if down:
        raise SystemExit(
            f"These agents are not running: {', '.join(down)}. "
            "Start them first (make detector, make investigator, make policy)."
        )


def publish(
    settings: Settings, scenarios: list[Scenario], stop: threading.Event
) -> dict[str, float]:
    producer = make_producer(settings, client_id="evaluation")
    entered: dict[str, float] = {}

    def send(txn) -> None:
        def delivered(err: KafkaError | None, msg: Message) -> None:
            if err is None:
                entered[txn.transaction_id] = msg.timestamp()[1] / 1000

        producer.produce(
            topics.TRANSACTIONS,
            key=txn.customer_id.encode(),
            value=txn.model_dump_json().encode(),
            on_delivery=delivered,
        )
        producer.poll(0)

    for scenario in scenarios:  # baselines first (back-dated, so no rule fires)
        for txn in scenario.history:
            send(txn)
    producer.flush(30)
    log.info("baselines published", scenarios=len(scenarios))

    schedule = Schedule()
    for scenario in scenarios:
        schedule.add(scenario.transactions)
    total = len(schedule)
    while len(schedule) and not stop.is_set():
        for txn in schedule.pop_due(datetime.now(UTC)):
            send(txn)
        if total - len(schedule) and (total - len(schedule)) % 25 == 0:
            log.info("releasing scenario transactions", sent=total - len(schedule), total=total)
        stop.wait(0.2)
    producer.flush(30)
    log.info("all scenario transactions sent", transactions=total)
    return entered


def wait_for_decisions(collected: Collected, stop: threading.Event, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    settled_at = time.monotonic() + SETTLE_S
    last_report = 0.0
    while not stop.is_set() and time.monotonic() < deadline:
        pending = collected.pending()
        if not pending and time.monotonic() >= settled_at:
            return
        if time.monotonic() - last_report >= PROGRESS_EVERY_S:
            log.info(
                "waiting for the agents",
                alerts=len(collected.alerts),
                decided=len(collected.decisions),
                dead_lettered=len(collected.dead),
                pending=len(pending),
            )
            last_report = time.monotonic()
        stop.wait(1)
    log.warning("stopped waiting", pending=len(collected.pending()))


def evaluate(
    scenarios: list[Scenario], collected: Collected, entered_kafka: dict[str, float]
) -> tuple[list[Outcome], dict[str, list[float]]]:
    latency: dict[str, list[float]] = {
        "end-to-end": [],
        "detect": [],
        "investigate": [],
        "decide": [],
    }
    outcomes = []
    for scenario in scenarios:
        alerts = [a for a in collected.alerts.values() if a.customer_id == scenario.customer_id]
        verdicts = []
        for alert in alerts:
            if alert.alert_id not in collected.decisions:
                continue
            decision, decided_at = collected.decisions[alert.alert_id]
            verdicts.append(decision.verdict.value)
            entered = entered_kafka.get(alert.trigger_transaction_id)
            if entered is not None:
                investigation = decision.investigation
                latency["end-to-end"].append(decided_at - entered)
                latency["detect"].append(alert.created_at.timestamp() - entered)
                latency["investigate"].append(
                    (investigation.created_at - alert.created_at).total_seconds()
                )
                latency["decide"].append(
                    (decision.created_at - investigation.created_at).total_seconds()
                )
        undecided = len(alerts) - len(verdicts)
        outcomes.append(
            Outcome(
                scenario.scenario_id,
                scenario.label,
                scenario.kind,
                combine(verdicts, undecided),
                alerts=len(alerts),
            )
        )
    return outcomes, latency


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m agent_mesh.evaluation")
    parser.add_argument("--per-fraud-kind", type=int, default=4, help="scenarios per fraud pattern")
    parser.add_argument("--per-negative-kind", type=int, default=4, help="per hard-negative kind")
    parser.add_argument("--normal", type=int, default=10, help="plain normal scenarios")
    parser.add_argument("--spacing", type=int, default=30, help="seconds between scenarios")
    parser.add_argument("--timeout-minutes", type=float, default=30)
    parser.add_argument("--out", default="eval/results.md")
    return parser.parse_args()


if __name__ == "__main__":
    main()
