import shutil
import tempfile
from pathlib import Path

import pytest

from consumer.delta_writer import DeltaLakeWriter


@pytest.fixture
def temp_table_path():
    tmp_dir = tempfile.mkdtemp()
    table_path = str(Path(tmp_dir) / "test_orders")
    yield table_path
    shutil.rmtree(tmp_dir, ignore_errors=True)


def sample_record(order_id="ord-1", event_type="created"):
    return {
        "order_id": order_id,
        "customer_id": "cust-1",
        "amount": 100.0,
        "currency": "USD",
        "region": "US-DFW",
        "event_time": "2026-01-15T10:00:00Z",
        "event_type": event_type,
        "ingested_at": "2026-01-15T10:00:05Z",
        "amount_usd": 100.0,
    }


def test_write_batch_creates_new_table(temp_table_path):
    writer = DeltaLakeWriter(temp_table_path)
    result = writer.write_batch([sample_record()])
    assert result == {"written": 1, "skipped_duplicates": 0}

    df = writer.read_all()
    assert len(df) == 1
    assert df.iloc[0]["order_id"] == "ord-1"


def test_write_batch_deduplicates_exact_repeat(temp_table_path):
    """
    Simulates Kafka's at-least-once delivery: the same event delivered
    twice (e.g., consumer restarted mid-batch before committing offsets)
    must only land once in Delta Lake.
    """
    writer = DeltaLakeWriter(temp_table_path)
    writer.write_batch([sample_record()])
    result = writer.write_batch([sample_record()])  # exact duplicate

    assert result == {"written": 0, "skipped_duplicates": 1}
    assert len(writer.read_all()) == 1


def test_write_batch_allows_different_event_types_for_same_order(temp_table_path):
    """
    order_id + event_type together form the dedup key, so a 'created' and
    a later 'refunded' event for the same order are both legitimate rows.
    """
    writer = DeltaLakeWriter(temp_table_path)
    writer.write_batch([sample_record(order_id="ord-1", event_type="created")])
    result = writer.write_batch([sample_record(order_id="ord-1", event_type="refunded")])

    assert result == {"written": 1, "skipped_duplicates": 0}
    assert len(writer.read_all()) == 2


def test_write_batch_appends_across_multiple_calls(temp_table_path):
    writer = DeltaLakeWriter(temp_table_path)
    writer.write_batch([sample_record(order_id="ord-1")])
    writer.write_batch([sample_record(order_id="ord-2")])
    writer.write_batch([sample_record(order_id="ord-3")])

    assert len(writer.read_all()) == 3


def test_write_batch_handles_empty_input(temp_table_path):
    writer = DeltaLakeWriter(temp_table_path)
    result = writer.write_batch([])
    assert result == {"written": 0, "skipped_duplicates": 0}
