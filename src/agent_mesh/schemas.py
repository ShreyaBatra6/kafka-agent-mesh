"""Kafka message schemas: the contract between services.

Every message on every topic is one of these models, serialised as JSON.
- Tolerant reader: unknown fields are ignored, so a producer can add an
  optional field without breaking consumers that haven't been updated yet.
- `schema_version` is bumped only for breaking changes.
- Events are frozen: they record facts that already happened, so nobody
  should mutate one after it is created.

Each schema is added in the stage that first produces it.
"""

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class Event(BaseModel):
    """Base class for every Kafka message."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    schema_version: int = 1


class Transaction(Event):
    """A card payment. Topic: `transactions`, key: `customer_id`."""

    transaction_id: str
    customer_id: str
    merchant: str
    merchant_category: str
    # float keeps the demo simple; real payment systems use integer minor
    # units (cents) or Decimal to avoid rounding errors.
    amount: float = Field(gt=0)
    currency: str = "EUR"
    country: str = Field(pattern=r"^[A-Z]{2}$", description="ISO-3166 alpha-2")
    device_id: str
    # AwareDatetime rejects timestamps without a timezone, which are a
    # classic source of bugs when services run in different zones.
    timestamp: AwareDatetime
