import pytest

from consumer.event_schema import (
    OrderEvent,
    SchemaValidationError,
    enrich_event,
    validate_event,
)


def make_event(**overrides) -> OrderEvent:
    base = {
        "order_id": "ord-1",
        "customer_id": "cust-1",
        "amount": 100.0,
        "currency": "USD",
        "region": "US-DFW",
        "event_time": "2026-01-15T10:00:00Z",
        "event_type": "created",
    }
    base.update(overrides)
    return OrderEvent(**base)


def test_from_dict_parses_valid_payload():
    payload = {
        "order_id": "ord-1", "customer_id": "cust-1", "amount": 50.0,
        "currency": "USD", "region": "US-DFW",
        "event_time": "2026-01-15T10:00:00Z", "event_type": "created",
    }
    event = OrderEvent.from_dict(payload)
    assert event.order_id == "ord-1"
    assert event.amount == 50.0


def test_from_dict_raises_on_missing_field():
    payload = {"order_id": "ord-1", "customer_id": "cust-1"}  # missing most fields
    with pytest.raises(SchemaValidationError, match="Missing required fields"):
        OrderEvent.from_dict(payload)


def test_validate_event_accepts_valid_created_event():
    event = make_event()
    validate_event(event)  # should not raise


def test_validate_event_rejects_zero_or_negative_amount_on_created():
    event = make_event(amount=-5.0)
    with pytest.raises(SchemaValidationError, match="amount > 0"):
        validate_event(event)


def test_validate_event_rejects_unknown_event_type():
    event = make_event(event_type="shipped")  # not in VALID_EVENT_TYPES
    with pytest.raises(SchemaValidationError, match="invalid event_type"):
        validate_event(event)


def test_validate_event_rejects_unsupported_currency():
    event = make_event(currency="JPY")
    with pytest.raises(SchemaValidationError, match="unsupported currency"):
        validate_event(event)


def test_validate_event_rejects_malformed_timestamp():
    event = make_event(event_time="not-a-date")
    with pytest.raises(SchemaValidationError, match="invalid event_time"):
        validate_event(event)


def test_validate_event_allows_negative_amount_for_refund():
    # Refunds represent money going back, only 'created' requires amount > 0
    event = make_event(amount=-25.0, event_type="refunded")
    validate_event(event)  # should not raise


def test_enrich_event_adds_ingestion_timestamp_and_usd_amount():
    event = make_event(amount=100.0, currency="EUR")
    enriched = enrich_event(event)
    assert "ingested_at" in enriched
    assert enriched["amount_usd"] == 108.0  # 100 * 1.08 fx rate


def test_enrich_event_usd_passthrough_has_no_conversion():
    event = make_event(amount=100.0, currency="USD")
    enriched = enrich_event(event)
    assert enriched["amount_usd"] == 100.0
