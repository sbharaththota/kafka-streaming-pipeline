"""
event_schema.py
-----------------
Defines the event contract for this pipeline and pure validation logic.
Kept dependency-free from kafka-python so schema/validation rules can be
unit tested without a broker running.
"""
from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Optional


class SchemaValidationError(Exception):
    """Raised when an incoming event fails schema or business-rule validation."""


@dataclass
class OrderEvent:
    """
    Represents a single order event flowing through the pipeline.
    This is intentionally a simple, realistic event shape: an e-commerce
    order stream, close enough to a real production schema to be a
    meaningful demo without unnecessary complexity.
    """
    order_id: str
    customer_id: str
    amount: float
    currency: str
    region: str
    event_time: str  # ISO-8601 string as received on the wire
    event_type: str  # "created" | "cancelled" | "refunded"

    def to_dict(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_dict(data: dict) -> "OrderEvent":
        required_fields = {
            "order_id", "customer_id", "amount", "currency",
            "region", "event_time", "event_type",
        }
        missing = required_fields - data.keys()
        if missing:
            raise SchemaValidationError(f"Missing required fields: {missing}")
        return OrderEvent(**{k: data[k] for k in required_fields})


VALID_EVENT_TYPES = {"created", "cancelled", "refunded"}
VALID_CURRENCIES = {"USD", "EUR", "GBP"}


def validate_event(event: OrderEvent) -> None:
    """
    Raises SchemaValidationError if the event violates business rules.
    Called by the consumer before an event is written downstream.
    """
    if event.amount <= 0 and event.event_type == "created":
        raise SchemaValidationError(
            f"order_id={event.order_id}: 'created' events must have amount > 0, got {event.amount}"
        )
    if event.event_type not in VALID_EVENT_TYPES:
        raise SchemaValidationError(
            f"order_id={event.order_id}: invalid event_type '{event.event_type}'"
        )
    if event.currency not in VALID_CURRENCIES:
        raise SchemaValidationError(
            f"order_id={event.order_id}: unsupported currency '{event.currency}'"
        )
    try:
        datetime.fromisoformat(event.event_time.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SchemaValidationError(
            f"order_id={event.order_id}: invalid event_time format: {exc}"
        ) from exc


def enrich_event(event: OrderEvent) -> dict:
    """
    Adds pipeline-derived fields before landing in the data lake:
    an ingestion timestamp and a normalized amount in USD (simple fixed-rate
    stand-in for a real FX lookup, kept deterministic so tests are stable).
    """
    fx_rates = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27}
    enriched = event.to_dict()
    enriched["ingested_at"] = datetime.now(timezone.utc).isoformat()
    enriched["amount_usd"] = round(event.amount * fx_rates[event.currency], 2)
    return enriched
