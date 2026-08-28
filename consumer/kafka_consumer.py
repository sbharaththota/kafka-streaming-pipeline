"""
kafka_consumer.py
--------------------
Thin wrapper around kafka-python's KafkaConsumer. Reads micro-batches,
hands them to stream_processor.process_batch() for the actual logic, and
only commits Kafka offsets after a batch is successfully written to Delta
Lake, this ordering is what makes the pipeline safe under consumer restarts:
if the process crashes mid-batch, Kafka replays the batch on restart, and
DeltaLakeWriter's deduplication (see delta_writer.py) prevents double-writes.

Requires a running Kafka broker to execute; the batch-processing logic it
calls does not (see tests/).
"""
from __future__ import annotations

import json
import logging

from kafka import KafkaConsumer

from consumer.delta_writer import DeltaLakeWriter
from consumer.stream_processor import process_batch

logger = logging.getLogger(__name__)


def run_consumer(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    delta_table_path: str,
    batch_size: int = 50,
) -> None:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=False,  # manual commit, only after successful write
        auto_offset_reset="earliest",
    )
    writer = DeltaLakeWriter(delta_table_path)

    batch = []
    try:
        for message in consumer:
            batch.append(message.value)
            if len(batch) >= batch_size:
                result = process_batch(batch, writer)
                logger.info("Processed batch: %s", result["summary"])
                consumer.commit()  # only commit offsets after a successful write
                batch = []
    except KeyboardInterrupt:
        logger.info("Shutting down consumer, flushing remaining batch...")
        if batch:
            process_batch(batch, writer)
            consumer.commit()
    finally:
        consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_consumer(
        bootstrap_servers="localhost:9092",
        topic="order-events",
        group_id="order-events-delta-writer",
        delta_table_path="./data/delta/order_events",
        batch_size=10,
    )
