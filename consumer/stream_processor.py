"""
stream_processor.py
---------------------
The core processing logic for the consumer side: takes a batch of raw
message payloads (dicts), validates them, enriches them, and writes valid
records to Delta Lake while routing invalid ones to a dead-letter list.

Deliberately has no dependency on kafka-python here, this function accepts
plain dicts and returns a plain summary, so it can be unit tested by just
calling it directly, and the real Kafka consumer (consumer/kafka_consumer.py)
is a thin wrapper that feeds it real messages.
"""
from __future__ import annotations

import logging
from typing import List

from consumer.delta_writer import DeltaLakeWriter
from consumer.event_schema import OrderEvent, SchemaValidationError, enrich_event, validate_event

logger = logging.getLogger(__name__)


def process_batch(raw_messages: List[dict], writer: DeltaLakeWriter) -> dict:
    """
    Processes a batch of raw event dicts end-to-end:
      1. Parse into OrderEvent (schema check)
      2. Validate business rules
      3. Enrich (FX conversion, ingestion timestamp)
      4. Write to Delta Lake, deduplicated

    Records that fail parsing/validation are routed to a dead-letter list
    instead of crashing the batch, one bad event should never block the
    rest of the batch from landing.
    """
    valid_enriched = []
    dead_letters = []

    for raw in raw_messages:
        try:
            event = OrderEvent.from_dict(raw)
            validate_event(event)
            valid_enriched.append(enrich_event(event))
        except SchemaValidationError as exc:
            logger.warning("Dead-lettering invalid event: %s | error=%s", raw, exc)
            dead_letters.append({"raw_event": raw, "error": str(exc)})

    write_result = writer.write_batch(valid_enriched)

    summary = {
        "received": len(raw_messages),
        "valid": len(valid_enriched),
        "dead_lettered": len(dead_letters),
        "written": write_result["written"],
        "skipped_duplicates": write_result["skipped_duplicates"],
    }
    logger.info("Batch processed: %s", summary)
    return {"summary": summary, "dead_letters": dead_letters}
