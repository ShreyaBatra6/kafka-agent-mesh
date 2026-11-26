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


def test_profile_exposes_a_brand_new_device_and_country():
    history = [txn(m * 60) for m in range(10)]  # 9 hours at home on the usual device
    history += [txn(600 + 0.5, country="BR", device="dev_new")]
    profile = build_profile("cust_0001", history)

    assert "median 40.00" in profile
    assert "DE 91% (first seen 10h ago)" in profile
    assert "BR 9% (first seen 0s ago)" in profile
    assert "dev_new 9% (first seen 0s ago)" in profile


def test_profile_of_unknown_customer_says_so():
    assert "new or unknown customer" in build_profile("cust_9999", [])


def test_tools_read_from_the_store():
    store = HistoryStore()
    for m in range(30):
        store.add(txn(m, amount=10.0 + m))
    profile_tool, recent_tool = make_tools(store)

    assert "30 transactions" in profile_tool.invoke({"customer_id": "cust_0001"})
    recent = recent_tool.invoke({"customer_id": "cust_0001", "limit": 3})
    assert recent.startswith("Last 3 transactions")
    assert "39.00 EUR" in recent  # the newest one
    assert "No transactions" in recent_tool.invoke({"customer_id": "cust_9999"})
