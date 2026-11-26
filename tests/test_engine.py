import random
from datetime import UTC, datetime, timedelta

from agent_mesh.detector.engine import COOLDOWN, DetectionEngine, alert_id_for
from agent_mesh.producer.generator import PATTERNS, make_customers, normal_transaction
from agent_mesh.producer.service import Schedule
from agent_mesh.schemas import RuleName, Transaction

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def txn(
    seconds: float,
    customer: str = "cust_0001",
    amount: float = 10.0,
    country: str = "DE",
    tid: str | None = None,
) -> Transaction:
    return Transaction(
        transaction_id=tid or f"{customer}-{seconds}",
        customer_id=customer,
        merchant="ShopNest",
        merchant_category="online_retail",
        amount=amount,
        country=country,
        device_id="dev_1",
        timestamp=T0 + timedelta(seconds=seconds),
    )


def run(engine: DetectionEngine, txns: list[Transaction]):
    return [a for a in map(engine.process, txns) if a is not None]


def test_a_burst_raises_exactly_one_alert():
    burst = [txn(s) for s in range(0, 48, 4)]  # 12 txns in 44s
    alerts = run(DetectionEngine(), burst)

    assert len(alerts) == 1
    assert alerts[0].trigger_transaction_id == burst[6].transaction_id  # the 7th
    assert [h.rule for h in alerts[0].rule_hits] == [RuleName.VELOCITY_BURST]


def test_rule_fires_again_after_cooldown():
    first = [txn(s) for s in range(0, 28, 4)]
    later = [txn(COOLDOWN.total_seconds() + 60 + s) for s in range(0, 28, 4)]
    assert len(run(DetectionEngine(), first + later)) == 2


def test_alert_id_is_deterministic_per_transaction():
    burst = [txn(s) for s in range(0, 28, 4)]
    a1 = run(DetectionEngine(), burst)[0]
    a2 = run(DetectionEngine(), burst)[0]  # e.g. a restarted detector replaying the same data

    assert a1.alert_id == a2.alert_id == alert_id_for(burst[-1].transaction_id)


def test_redelivered_transaction_is_not_counted_twice():
    six = [txn(s) for s in range(0, 24, 4)]
    redelivered = [six[-1]]  # at-least-once delivery: same message again
    assert run(DetectionEngine(), six + redelivered) == []


def test_customers_have_independent_windows():
    # 7 txns in a minute, but spread over two customers: no burst.
    mixed = [txn(s, customer=f"cust_000{i % 2}") for i, s in enumerate(range(0, 28, 4))]
    assert run(DetectionEngine(), mixed) == []


def test_one_transaction_can_trip_several_rules():
    history = [txn(i * 600, amount=30.0) for i in range(6)]
    hop = [txn(4000, country="BR", amount=40.0), txn(4060, country="VN", amount=40.0)]
    trigger = txn(4120, country="MX", amount=2000.0)

    [alert] = run(DetectionEngine(), history + hop + [trigger])
    assert {h.rule for h in alert.rule_hits} == {RuleName.COUNTRY_HOPPING, RuleName.UNUSUAL_AMOUNT}


def test_cooldown_is_per_rule():
    history = [txn(i * 600, amount=30.0) for i in range(6)]
    engine = DetectionEngine()
    run(engine, history + [txn(4000 + s) for s in range(0, 28, 4)])  # velocity alert
    [alert] = run(engine, [txn(4100, amount=3000.0)])  # amount rule still free to fire

    assert [h.rule for h in alert.rule_hits] == [RuleName.UNUSUAL_AMOUNT]


def test_alert_carries_recent_evidence_including_the_trigger():
    old = txn(0)
    burst = [txn(3600 + s) for s in range(0, 28, 4)]
    [alert] = run(DetectionEngine(), [old, *burst])

    ids = [t.transaction_id for t in alert.recent_transactions]
    assert ids == [t.transaction_id for t in burst]  # an hour-old txn isn't evidence


def test_backtest_on_generated_traffic():
    """Regression guard for tuning: 40 simulated minutes, 500 customers at 5 tx/s.

    Run with a fixed seed. Rules must catch nearly all injected fraud while
    normal traffic stays well under 1 false alert per minute, because every
    alert costs LLM calls downstream.
    """
    rng = random.Random(1)
    customers = make_customers(500, seed=42)
    engine, schedule = DetectionEngine(), Schedule()
    warmup, minutes = 20, 40
    fraud_ids: dict[str, int] = {}
    incidents, caught, false_alerts = 0, set(), 0

    for step in range(5 * 60 * minutes):
        now = T0 + timedelta(seconds=step / 5)
        measuring = now > T0 + timedelta(minutes=warmup)
        if measuring and rng.random() < 0.004:
            pattern = PATTERNS[rng.choice(sorted(PATTERNS))]
            fraud = pattern(rng.choice(customers), now, rng)
            fraud_ids.update({t.transaction_id: incidents for t in fraud})
            incidents += 1
            schedule.add(fraud)
        for t in [normal_transaction(rng.choice(customers), now, rng), *schedule.pop_due(now)]:
            alert = engine.process(t)
            if alert and measuring:
                if t.transaction_id in fraud_ids:
                    caught.add(fraud_ids[t.transaction_id])
                else:
                    false_alerts += 1

    assert incidents >= 15
    assert len(caught) / incidents >= 0.9
    assert false_alerts / (minutes - warmup) < 1.0
