"""
event_producer.py
--------------------
Thin wrapper around kafka-python's KafkaProducer, adds retry configuration,
JSON serialization, and a simulate() helper for generating realistic demo
traffic without needing an upstream order system.

This file requires a running Kafka broker to actually execute; the
processing logic it feeds (consumer/stream_processor.py) does not, and is
what the test suite exercises directly.
"""
from __future__ import annotations

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


class OrderEventProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            retries=5,
            acks="all",  # wait for full ISR acknowledgment, favor durability over latency
            linger_ms=50,
        )

    def send_event(self, event: dict) -> None:
        # Partition by order_id so all events for one order land in order
        self.producer.send(self.topic, key=event["order_id"], value=event)

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.close()


def generate_sample_event(force_invalid: bool = False) -> dict:
    """
    Generates a realistic order event for demo/local testing.
    force_invalid produces a deliberately bad record (negative amount)
    to demonstrate the dead-letter path end to end.
    """
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"cust_{random.randint(1000, 9999)}",
        "amount": -10.0 if force_invalid else round(random.uniform(5, 500), 2),
        "currency": random.choice(["USD", "EUR", "GBP"]),
        "region": random.choice(["US-DFW", "US-NYC", "EU-LDN"]),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "event_type": "created",
    }


if __name__ == "__main__":
    # Local demo: produces 20 sample events, 2 of them deliberately invalid,
    # so you can watch the consumer dead-letter them in real time.
    producer = OrderEventProducer(bootstrap_servers="localhost:9092", topic="order-events")
    for i in range(20):
        invalid = i % 10 == 0
        event = generate_sample_event(force_invalid=invalid)
        producer.send_event(event)
        print(f"Sent {'[INVALID]' if invalid else ''} order_id={event['order_id']}")
        time.sleep(0.2)
    producer.flush()
    producer.close()
