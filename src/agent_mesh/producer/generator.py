"""Synthetic card transactions: everyday spending plus fraud patterns.

Everything here is a pure function of (customer, time, random generator), with
no Kafka involved, so it is easy to unit test: a seeded generator gives
reproducible output.

Why not Faker? We need statistical control rather than random names. Each
customer has a home country, usual devices and a typical spend, which gives
the detector a realistic baseline to compare against.
"""

import math
import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from agent_mesh.schemas import Transaction


@dataclass(frozen=True)
class Category:
    merchants: tuple[str, ...]
    median_amount: float  # EUR
    spread: float  # log-normal sigma: higher = more variable amounts


# Amounts are log-normal: most purchases sit near the median, with a long tail
# of occasional big ones. That is how real card spend looks, and it means
# normal traffic sometimes trips the detector, just like in production.
CATEGORIES: dict[str, Category] = {
    "grocery": Category(("FreshMart", "GreenBasket", "DailyGrocer"), 35.0, 0.5),
    "restaurant": Category(("Corner Bistro", "Noodle House", "La Piazza"), 28.0, 0.5),
    "fuel": Category(("QuickFuel", "RoadStar"), 55.0, 0.3),
    "pharmacy": Category(("CityPharma", "WellCare"), 20.0, 0.5),
    "subscription": Category(("StreamBox", "TuneFlow", "CloudDrive"), 12.0, 0.3),
    "online_retail": Category(("ShopNest", "CartCloud", "BuyBox"), 45.0, 0.6),
    "electronics": Category(("VoltTech", "PixelPoint"), 180.0, 0.6),
    "travel": Category(("SkyWay Air", "RailLink", "StayEasy Hotels"), 250.0, 0.6),
}
EVERYDAY = ("grocery", "restaurant", "fuel", "pharmacy", "subscription", "online_retail")
# Rare, expensive purchases. Keeping them rare matters: a customer who bought
# flights in 1 of every 4 purchases would make "10x their median" meaningless.
BIG_TICKET = ("electronics", "travel")
BIG_TICKET_SHARE = 0.02

HOME_COUNTRIES = ("DE", "FR", "NL", "ES", "IT", "IE", "PL", "SE", "AT", "BE")
# Far-away countries used by the country-hopping pattern.
DISTANT_COUNTRIES = ("BR", "MX", "AR", "NG", "ZA", "TR", "TH", "VN", "PH", "ID")


@dataclass(frozen=True)
class Customer:
    customer_id: str
    home_country: str
    # The one foreign country they sometimes pay in (holidays, cross-border
    # commute). A fixed country, not a random one per purchase: real people
    # don't pay in Sweden and then in Italy four minutes later.
    travel_country: str
    devices: tuple[str, ...]  # devices[0] is the one they use most
    favourite_categories: tuple[str, ...]  # everyday categories they mostly buy in
    spend_multiplier: float  # 0.5 = frugal, 2.5 = big spender

    @property
    def typical_amount(self) -> float:
        """Rough median purchase for this customer, in EUR."""
        medians = sorted(CATEGORIES[c].median_amount for c in self.favourite_categories)
        return medians[len(medians) // 2] * self.spend_multiplier


def make_customers(n: int, seed: int, prefix: str = "cust") -> list[Customer]:
    """Same (n, seed) gives the same customers in every process.

    That is what lets `inject` (a separate process) target a customer whose
    normal history the main producer has already been building. The evaluation
    uses its own prefix, so its customers never mix with live traffic.
    """
    rng = random.Random(seed)
    customers = []
    for i in range(n):
        home, travel = rng.sample(HOME_COUNTRIES, k=2)
        customers.append(
            Customer(
                customer_id=f"{prefix}_{i:04d}",
                home_country=home,
                travel_country=travel,
                devices=tuple(_new_device_id(rng) for _ in range(rng.randint(1, 2))),
                favourite_categories=tuple(rng.sample(EVERYDAY, k=3)),
                spend_multiplier=round(rng.uniform(0.5, 2.5), 2),
            )
        )
    return customers


def normal_transaction(customer: Customer, at: datetime, rng: random.Random) -> Transaction:
    """Everyday spend: mostly favourite categories, home country, usual device."""
    roll = rng.random()
    if roll < BIG_TICKET_SHARE:
        category = rng.choice(BIG_TICKET)
    elif roll < BIG_TICKET_SHARE + 0.08:
        category = rng.choice(EVERYDAY)
    else:
        category = rng.choice(customer.favourite_categories)
    # ~2% of purchases happen abroad. Paying in one foreign country is
    # normal, so the detector must not flag it on its own.
    country = customer.home_country if rng.random() < 0.98 else customer.travel_country
    device = customer.devices[0] if rng.random() < 0.9 else rng.choice(customer.devices)
    return _transaction(
        customer,
        at=at,
        category=category,
        amount=_typical_amount_for(category, customer, rng),
        country=country,
        device_id=device,
        rng=rng,
    )


# --- Fraud patterns ---------------------------------------------------------
# Each returns the whole pattern up front, with timestamps starting at `start`.
# The producer then releases each transaction when its timestamp arrives.


def velocity_burst(customer: Customer, start: datetime, rng: random.Random) -> list[Transaction]:
    """Card testing: many small online payments within a minute, all from a
    device the customer has never used, to check that a stolen card works."""
    device = _new_device_id(rng)
    txns = []
    at = start
    for _ in range(rng.randint(8, 12)):
        txns.append(
            _transaction(
                customer,
                at=at,
                category=rng.choice(("online_retail", "subscription")),
                amount=round(rng.uniform(1.0, 25.0), 2),
                country=customer.home_country,
                device_id=device,
                rng=rng,
            )
        )
        at += timedelta(seconds=rng.uniform(2, 5))
    return txns


def country_hopping(customer: Customer, start: datetime, rng: random.Random) -> list[Transaction]:
    """Cloned card: used in 3-4 far-apart countries within a few minutes.
    One cardholder can't physically travel that fast."""
    device = _new_device_id(rng)
    txns = []
    at = start
    for country in rng.sample(DISTANT_COUNTRIES, k=rng.randint(3, 4)):
        category = rng.choice(("electronics", "online_retail", "travel"))
        txns.append(
            _transaction(
                customer,
                at=at,
                category=category,
                amount=_typical_amount_for(category, customer, rng),
                country=country,
                device_id=device,
                rng=rng,
            )
        )
        at += timedelta(seconds=rng.uniform(20, 60))
    return txns


def unusual_amount(customer: Customer, start: datetime, rng: random.Random) -> list[Transaction]:
    """Account takeover cash-out: one purchase 20-40x this customer's typical
    spend (at least EUR 1000). Same country and usual device, so the amount is
    the only signal."""
    amount = max(1000.0, customer.typical_amount * rng.uniform(20, 40))
    return [
        _transaction(
            customer,
            at=start,
            category=rng.choice(("electronics", "travel")),
            amount=round(amount, 2),
            country=customer.home_country,
            device_id=customer.devices[0],
            rng=rng,
        )
    ]


FraudPattern = Callable[[Customer, datetime, random.Random], list[Transaction]]

PATTERNS: dict[str, FraudPattern] = {
    "velocity_burst": velocity_burst,
    "country_hopping": country_hopping,
    "unusual_amount": unusual_amount,
}


# --- Helpers ----------------------------------------------------------------


def _new_device_id(rng: random.Random) -> str:
    return f"dev_{rng.getrandbits(32):08x}"


def _typical_amount_for(category: str, customer: Customer, rng: random.Random) -> float:
    cat = CATEGORIES[category]
    value = rng.lognormvariate(math.log(cat.median_amount * customer.spend_multiplier), cat.spread)
    return round(max(value, 1.0), 2)


def _transaction(
    customer: Customer,
    *,
    at: datetime,
    category: str,
    amount: float,
    country: str,
    device_id: str,
    rng: random.Random,
) -> Transaction:
    return Transaction(
        # uuid4 comes from OS randomness, not `rng`, so two producer processes
        # with the same seed still never emit the same transaction_id.
        transaction_id=str(uuid.uuid4()),
        customer_id=customer.customer_id,
        merchant=rng.choice(CATEGORIES[category].merchants),
        merchant_category=category,
        amount=amount,
        country=country,
        device_id=device_id,
        timestamp=at,
    )
