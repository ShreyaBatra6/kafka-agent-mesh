"""Scenario sanity, checked offline: every fraud and hard-negative scenario
must actually trip the detector, or the evaluation would measure nothing."""

from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest

from agent_mesh.detector.engine import DetectionEngine
from agent_mesh.evaluation.scenarios import FRAUD_KINDS, HARD_NEGATIVE_KINDS, build_scenarios

START = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
SCENARIOS = build_scenarios(
    per_fraud_kind=4, per_negative_kind=4, normal=10, start=START, spacing=timedelta(seconds=30)
)


def alerts_for(scenario):
    engine = DetectionEngine()
    for txn in scenario.history:
        engine.process(txn)
    return [a for a in map(engine.process, scenario.transactions) if a is not None]


def test_mix_and_labels():
    kinds = Counter(s.kind for s in SCENARIOS)
    assert all(kinds[k] == 4 for k in (*FRAUD_KINDS, *HARD_NEGATIVE_KINDS))
    assert kinds["normal"] == 10
    assert {s.label for s in SCENARIOS if s.kind in FRAUD_KINDS} == {"fraud"}
    assert {s.label for s in SCENARIOS if s.kind not in FRAUD_KINDS} == {"legit"}


def test_each_scenario_has_its_own_eval_customer_and_baseline():
    customers = [s.customer_id for s in SCENARIOS]
    assert len(set(customers)) == len(customers)
    assert all(c.startswith("eval_run_") for c in customers)
    assert all(len(s.history) >= 24 for s in SCENARIOS)
    assert all(s.history[-1].timestamp < s.transactions[0].timestamp for s in SCENARIOS)


def test_customer_ids_differ_between_runs():
    # Reused IDs would hit the detector's cooldown from the previous run.
    def ids(run_id):
        return {
            s.customer_id
            for s in build_scenarios(
                per_fraud_kind=1,
                per_negative_kind=1,
                normal=1,
                start=START,
                spacing=timedelta(seconds=30),
                run_id=run_id,
            )
        }

    assert not ids("a") & ids("b")


@pytest.mark.parametrize("kind", [*FRAUD_KINDS, *HARD_NEGATIVE_KINDS])
def test_fraud_and_hard_negatives_trip_the_detector(kind):
    for scenario in (s for s in SCENARIOS if s.kind == kind):
        assert alerts_for(scenario), f"{scenario.scenario_id} ({kind}) raised no alert"


def test_returning_big_spender_really_has_a_bigger_earlier_purchase():
    for s in (s for s in SCENARIOS if s.kind == "returning_big_spender"):
        assert max(t.amount for t in s.history) > s.transactions[0].amount


def test_shopping_spree_uses_the_usual_device_at_home():
    for s in (s for s in SCENARIOS if s.kind == "shopping_spree"):
        baseline_devices = {t.device_id for t in s.history}
        baseline_countries = {t.country for t in s.history}
        assert {t.device_id for t in s.transactions} <= baseline_devices
        assert {t.country for t in s.transactions} <= baseline_countries
