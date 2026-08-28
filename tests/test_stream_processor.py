import shutil
import tempfile
from pathlib import Path

import pytest

from consumer.delta_writer import DeltaLakeWriter
from consumer.stream_processor import process_batch


@pytest.fixture
def writer():
    tmp_dir = tempfile.mkdtemp()
    table_path = str(Path(tmp_dir) / "orders")
    yield DeltaLakeWriter(table_path)
    shutil.rmtree(tmp_dir, ignore_errors=True)


def valid_raw_event(order_id="ord-1"):
    return {
        "order_id": order_id,
        "customer_id": "cust-1",
        "amount": 100.0,
        "currency": "USD",
        "region": "US-DFW",
        "event_time": "2026-01-15T10:00:00Z",
        "event_type": "created",
    }


def invalid_raw_event(order_id="ord-bad"):
    # Negative amount on a 'created' event violates business rules
    return {
        "order_id": order_id,
        "customer_id": "cust-1",
        "amount": -50.0,
        "currency": "USD",
        "region": "US-DFW",
        "event_time": "2026-01-15T10:00:00Z",
        "event_type": "created",
    }


def malformed_raw_event():
    return {"order_id": "ord-missing-fields"}  # missing required fields entirely


def test_process_batch_writes_all_valid_events(writer):
    batch = [valid_raw_event("ord-1"), valid_raw_event("ord-2")]
    result = process_batch(batch, writer)

    assert result["summary"]["received"] == 2
    assert result["summary"]["valid"] == 2
    assert result["summary"]["written"] == 2
    assert result["summary"]["dead_lettered"] == 0
    assert result["dead_letters"] == []


def test_process_batch_dead_letters_invalid_events_without_failing_batch():
    """
    Core reliability guarantee: one bad event in a batch of otherwise-valid
    events must not prevent the good events from landing.
    """
    tmp_dir = tempfile.mkdtemp()
    w = DeltaLakeWriter(str(Path(tmp_dir) / "orders"))
    try:
        batch = [
            valid_raw_event("ord-1"),
            invalid_raw_event("ord-bad"),
            valid_raw_event("ord-2"),
        ]
        result = process_batch(batch, w)

        assert result["summary"]["received"] == 3
        assert result["summary"]["valid"] == 2
        assert result["summary"]["written"] == 2
        assert result["summary"]["dead_lettered"] == 1
        assert len(result["dead_letters"]) == 1
        assert result["dead_letters"][0]["raw_event"]["order_id"] == "ord-bad"
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def test_process_batch_dead_letters_malformed_events(writer):
    batch = [malformed_raw_event()]
    result = process_batch(batch, writer)

    assert result["summary"]["dead_lettered"] == 1
    assert result["summary"]["written"] == 0
    assert "Missing required fields" in result["dead_letters"][0]["error"]


def test_process_batch_deduplicates_redelivered_events(writer):
    """
    Simulates a consumer crash-and-replay: the exact same batch arrives
    twice (Kafka at-least-once semantics). The second call must not
    duplicate rows in Delta Lake.
    """
    batch = [valid_raw_event("ord-1")]
    process_batch(batch, writer)
    second_result = process_batch(batch, writer)  # redelivered batch

    assert second_result["summary"]["written"] == 0
    assert second_result["summary"]["skipped_duplicates"] == 1


def test_process_batch_handles_empty_batch(writer):
    result = process_batch([], writer)
    assert result["summary"]["received"] == 0
    assert result["summary"]["written"] == 0
