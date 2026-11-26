"""Kafka message schemas: the contract between services.

Every message on every topic is one of these models, serialised as JSON.
- Tolerant reader: unknown fields are ignored, so a producer can add an
  optional field without breaking consumers that haven't been updated yet.
- `schema_version` is bumped only for breaking changes.
- Events are frozen: they record facts that already happened, so nobody
  should mutate one after it is created.

Each schema is added in the stage that first produces it.
"""

import uuid
from enum import StrEnum

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


def derived_id(kind: str, source_id: str) -> str:
    """Deterministic ID for an event derived from another one.

    Same source -> same ID, even after a crash and replay. A random uuid4
    would give a replayed event a *new* ID, and no downstream deduplication
    could ever recognise it as a duplicate.
    """
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"kafka-agent-mesh/{kind}/{source_id}"))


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


class RuleName(StrEnum):
    VELOCITY_BURST = "velocity_burst"
    COUNTRY_HOPPING = "country_hopping"
    UNUSUAL_AMOUNT = "unusual_amount"


class RuleHit(BaseModel):
    model_config = ConfigDict(frozen=True)

    rule: RuleName
    detail: str = Field(description="human-readable evidence, e.g. '8 transactions in 60s'")


class Alert(Event):
    """A transaction that tripped at least one rule. Topic: `alerts`, key: `customer_id`."""

    # Deterministic: derived from trigger_transaction_id, so replaying the
    # same transaction produces the same alert_id and downstream dedup works.
    alert_id: str
    customer_id: str
    trigger_transaction_id: str
    rule_hits: list[RuleHit] = Field(min_length=1)
    # The customer's transactions in the last few minutes, up to and including
    # the trigger. This is the evidence the rules looked at, carried in the
    # event so the investigator doesn't have to look it up.
    recent_transactions: list[Transaction]
    created_at: AwareDatetime


class Investigation(Event):
    """The investigator agent's findings. Topic: `investigations`, key: `customer_id`.

    Only risk_score, hypothesis and evidence come from the LLM. IDs,
    timestamps and provenance are always set by code: a model must never
    invent fields that deduplication or latency measurement depend on.
    """

    investigation_id: str  # deterministic: derived from alert_id
    alert_id: str
    customer_id: str
    risk_score: float = Field(ge=0, le=1)
    hypothesis: str
    evidence: list[str]
    tools_used: list[str] = Field(description="tools the agent chose to call, in order")
    model: str = Field(description="provider/model that produced the findings")
    alert: Alert  # parent embedded: the policy agent needs no lookups
    created_at: AwareDatetime


class Verdict(StrEnum):
    BLOCK = "BLOCK"  # decline, freeze the card, notify the customer
    REVIEW = "REVIEW"  # hold for a human analyst to verify with the customer
    ALLOW = "ALLOW"  # approve, no action


class PolicyCitation(BaseModel):
    """A policy section a decision relies on. Title and heading are copied from
    the retrieved section by code, so a citation can't quote invented text."""

    model_config = ConfigDict(frozen=True)

    section_id: str  # "POL-002 §2"
    title: str
    heading: str


class Decision(Event):
    """Final verdict on an alert. Topic: `decisions`, key: `customer_id`.

    The full chain (decision -> investigation -> alert -> transactions) is
    embedded, so this one event is a complete audit record.
    """

    decision_id: str  # deterministic: derived from investigation_id
    alert_id: str
    customer_id: str
    verdict: Verdict
    justification: str
    citations: list[PolicyCitation]
    guardrails: list[str] = Field(
        description="deterministic corrections applied to the LLM's draft, empty if none"
    )
    model: str
    investigation: Investigation
    created_at: AwareDatetime


class DeadLetter(Event):
    """A message a service could not process. Topic: `dlq`, key: the original key.

    Carries everything needed to investigate and replay it: where it came
    from, who failed, why, and the original bytes.
    """

    source_topic: str
    source_partition: int
    source_offset: int
    failed_service: str
    error_type: str
    error_message: str
    attempts: int
    original_key: str | None
    original_value: str  # raw text: a poison message may not even be valid JSON
    failed_at: AwareDatetime
