import random
from datetime import UTC, datetime, timedelta

from agent_mesh.producer.generator import make_customers, velocity_burst
from agent_mesh.producer.service import Schedule

START = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def test_schedule_releases_only_due_transactions_in_time_order():
    customer = make_customers(1, seed=1)[0]
    burst = velocity_burst(customer, START, random.Random(3))
    schedule = Schedule()
    schedule.add(reversed(burst))  # insertion order must not matter

    assert schedule.pop_due(START - timedelta(seconds=1)) == []
    assert schedule.pop_due(START) == [burst[0]]

    rest = schedule.pop_due(burst[-1].timestamp)
    assert rest == burst[1:]
    assert len(schedule) == 0
