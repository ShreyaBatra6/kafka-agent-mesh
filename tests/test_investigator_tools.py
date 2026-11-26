from datetime import UTC, datetime, timedelta

from agent_mesh.investigator.history import HistoryStore
from agent_mesh.investigator.tools import build_profile, make_tools
from agent_mesh.schemas import Transaction

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def txn(minutes: float, amount=40.0, country="DE", device="dev_home", customer="cust_0001"):
    return Transaction(
        transaction_id=f"{customer}-{minutes}",
        customer_id=customer,
        merchant="FreshMart",
        merchant_category="grocery",
        amount=amount,
        country=country,
        device_id=device,
        timestamp=T0 + timedelta(minutes=minutes),
    )


def test_store_keeps_the_most_recent_per_customer_oldest_first():
    store = HistoryStore(max_per_customer=3)
    for m in range(5):
        store.add(txn(m))
    store.add(txn(0, customer="cust_0002"))

    assert [t.transaction_id for t in store.recent("cust_0001")] == [
        "cust_0001-2",
        "cust_0001-3",
        "cust_0001-4",
    ]
    assert store.recent("cust_0001", limit=1)[0].transaction_id == "cust_0001-4"
    assert store.recent("nobody") == []
    assert store.stats() == (2, 4)


def test_profile_flags_new_device_and_country_against_the_baseline():
    history = [txn(m * 60) for m in range(10)]  # 9 hours at home on the usual device
    burst = [txn(600 + m * 0.1, amount=5.0, country="BR", device="dev_new") for m in range(7)]
    profile = build_profile("cust_0001", history + burst)

    assert "Baseline for cust_0001: 10 transactions" in profile
    assert "median 40.00" in profile
    # The burst must not dilute the baseline (the bug this design fixes).
    assert "devices: dev_home 100%" in profile
    assert "NEW devices never seen in the baseline: dev_new (7 transactions)" in profile
    assert "NEW countries never seen in the baseline: BR (7 transactions)" in profile


def test_profile_of_a_big_but_familiar_purchase_shows_nothing_new():
    history = [txn(m * 60, amount=a) for m, a in enumerate([40, 900, 35, 50, 1200, 45])]
    profile = build_profile("cust_0001", history + [txn(400, amount=1100.0)])

    assert "devices: all seen before" in profile
    assert "countries: all seen before" in profile
    assert "above anything in the baseline" not in profile  # 1100 < previous max 1200


def test_profile_flags_an_amount_above_the_baseline_max():
    history = [txn(m * 60) for m in range(6)] + [txn(400, amount=2500.0)]
    assert "above anything in the baseline (max 40.00)" in build_profile("cust_0001", history)


def test_profile_of_unknown_customer_says_so():
    assert "new or unknown customer" in build_profile("cust_9999", [])


def test_tools_read_from_the_store():
    store = HistoryStore()
    for m in range(30):
        store.add(txn(m, amount=10.0 + m))
    profile_tool, recent_tool = make_tools(store)

    assert "Baseline for cust_0001: 15 transactions" in profile_tool.invoke(
        {"customer_id": "cust_0001"}
    )
    recent = recent_tool.invoke({"customer_id": "cust_0001", "limit": 3})
    assert recent.startswith("Last 3 transactions")
    assert "39.00 EUR" in recent  # the newest one
    assert "No transactions" in recent_tool.invoke({"customer_id": "cust_9999"})
