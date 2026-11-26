from datetime import UTC, datetime, timedelta

from agent_mesh.detector.rules import RuleConfig, country_hopping, unusual_amount, velocity_burst
from agent_mesh.schemas import RuleName, Transaction

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
CFG = RuleConfig()


def txn(seconds: float = 0, amount: float = 30.0, country: str = "DE") -> Transaction:
    return Transaction(
        transaction_id=f"t-{seconds}-{amount}-{country}",
        customer_id="cust_0001",
        merchant="FreshMart",
        merchant_category="grocery",
        amount=amount,
        country=country,
        device_id="dev_1",
        timestamp=T0 + timedelta(seconds=seconds),
    )


# --- velocity_burst ----------------------------------------------------------


def test_velocity_fires_at_threshold_within_window():
    history = [txn(s) for s in range(0, 60, 10)]  # 6 earlier txns at 0,10,...,50s
    hit = velocity_burst(history, txn(55), CFG)  # 7th inside 60s

    assert hit is not None
    assert hit.rule is RuleName.VELOCITY_BURST
    assert "7 transactions" in hit.detail


def test_velocity_ignores_one_below_threshold():
    history = [txn(s) for s in range(0, 50, 10)]  # 5 earlier txns
    assert velocity_burst(history, txn(55), CFG) is None


def test_velocity_ignores_transactions_older_than_the_window():
    history = [txn(s) for s in range(0, 60, 10)]
    # At t=65s the txn from t=0 is 65s old, so only 6 are inside the 60s window.
    assert velocity_burst(history, txn(65), CFG) is None


def test_velocity_uses_event_time_not_arrival_order():
    # Six txns spread over an hour arrive back-to-back: still not a burst.
    history = [txn(s) for s in range(0, 3600, 600)]
    assert velocity_burst(history, txn(3600), CFG) is None


# --- country_hopping ---------------------------------------------------------


def test_country_hopping_fires_on_three_countries_and_lists_them_in_order():
    history = [txn(0, country="DE"), txn(60, country="BR")]
    hit = country_hopping(history, txn(120, country="VN"), CFG)

    assert hit is not None
    assert "DE -> BR -> VN" in hit.detail


def test_two_countries_is_normal_travel():
    history = [txn(0, country="DE"), txn(60, country="FR"), txn(90, country="DE")]
    assert country_hopping(history, txn(120, country="FR"), CFG) is None


def test_country_hopping_ignores_countries_outside_the_window():
    history = [txn(0, country="BR"), txn(10, country="VN")]
    at = CFG.country_window.total_seconds() + 30  # BR and VN are now too old
    assert country_hopping(history, txn(at, country="DE"), CFG) is None


# --- unusual_amount ----------------------------------------------------------


def baseline(n: int = 10, amount: float = 40.0) -> list[Transaction]:
    return [txn(i * 600, amount=amount) for i in range(n)]


def test_unusual_amount_fires_far_above_median():
    hit = unusual_amount(baseline(), txn(10_000, amount=1200.0), CFG)

    assert hit is not None
    assert "30.0x" in hit.detail
    assert "median of 40.00" in hit.detail


def test_amount_exactly_at_multiplier_does_not_fire():
    # Median 100 -> limit is 10 x 100 = 1000 (above the floor). Must be strictly above.
    assert unusual_amount(baseline(amount=100.0), txn(10_000, amount=1000.0), CFG) is None
    assert unusual_amount(baseline(amount=100.0), txn(10_000, amount=1000.01), CFG) is not None


def test_floor_protects_frugal_customers():
    # 10x a 15 EUR median is only 150 EUR: without the floor, a normal
    # 300 EUR purchase would be flagged.
    assert unusual_amount(baseline(amount=15.0), txn(10_000, amount=300.0), CFG) is None
    assert unusual_amount(baseline(amount=15.0), txn(10_000, amount=801.0), CFG) is not None


def test_unusual_amount_needs_enough_history():
    short = baseline(n=CFG.amount_min_history - 1)
    assert unusual_amount(short, txn(10_000, amount=5000.0), CFG) is None


def test_median_resists_one_earlier_outlier():
    # One earlier 900 EUR purchase would drag a mean up to ~120 and hide the
    # 1000 EUR fraud. The median stays at 40.
    history = baseline(n=9) + [txn(9 * 600, amount=900.0)]
    assert unusual_amount(history, txn(10_000, amount=1000.0), CFG) is not None
