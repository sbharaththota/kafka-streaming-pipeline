# Real-Time Kafka Streaming Pipeline to Delta Lake

A Kafka-to-Delta-Lake streaming pipeline demonstrating schema validation,
dead-letter routing, and exactly-once-per-key landing under Kafka's
at-least-once delivery guarantees, built as a portfolio project.

## What this demonstrates

- **Real Kafka producer/consumer** using `kafka-python`, partitioned by
  `order_id` so all events for a given order land in order.
- **Schema and business-rule validation** before anything is written
  downstream, invalid events are routed to a dead-letter list instead of
  crashing the batch or silently corrupting the dataset.
- **Real Delta Lake tables** (via the lightweight `deltalake` / delta-rs
  bindings, no Spark or JVM required) with deduplication on
  `(order_id, event_type)`, so Kafka's at-least-once redelivery on
  consumer restart never produces duplicate rows.
- **Manual offset commits**: the consumer only commits Kafka offsets
  *after* a batch is successfully written to Delta Lake. If the process
  crashes mid-batch, Kafka replays the batch on restart, and the writer's
  deduplication makes that replay safe.
- **Business logic fully decoupled from Kafka**: `stream_processor.py`
  and `delta_writer.py` take plain Python dicts in and out, they don't
  import `kafka-python` at all. This is what lets 20 tests run in under
  half a second with no broker running.

## Honest scope

This processes a simulated e-commerce order event stream at demo scale,
not production volume. What it's meant to show is the **reliability
pattern**: schema validation, dead-lettering, idempotent writes, and
crash-safe offset management, the parts of a streaming pipeline that
actually determine whether it's trustworthy in production, applied at a
scale you can run and read end to end.

## Project structure

```
kafka-streaming-pipeline/
├── producer/
│   └── event_producer.py       # Kafka producer + demo event generator
├── consumer/
│   ├── event_schema.py         # Event contract + validation (no Kafka dep)
│   ├── delta_writer.py         # Delta Lake writer with dedup (no Kafka dep)
│   ├── stream_processor.py     # Batch processing logic (no Kafka dep)
│   └── kafka_consumer.py       # Kafka-facing consumer wiring
├── tests/                      # 20 tests, run without a broker
├── docker/
│   └── docker-compose.yml      # Real Kafka + Zookeeper, one command
└── .github/workflows/ci.yml    # Runs the test suite on every push
```

## Running the tests

No Kafka broker required:

```bash
pip install -r requirements-test.txt
pytest tests/ -v
```

```
20 passed in 0.48s
```

## Running the real pipeline end to end

**1. Start Kafka:**
```bash
cd docker
docker compose up -d
```

**2. Install full dependencies:**
```bash
pip install -r requirements.txt
```

**3. Start the consumer** (in one terminal):
```bash
python -m consumer.kafka_consumer
```

**4. Produce demo events** (in another terminal):
```bash
python -m producer.event_producer
```

You'll see the consumer log batches as they're processed, including any
dead-lettered invalid events, and land valid records into a real Delta Lake
table at `./data/delta/order_events`.

**5. Inspect the landed data:**
```python
from deltalake import DeltaTable
df = DeltaTable("./data/delta/order_events").to_pandas()
print(df)
```

## Key design decisions

**Why offsets are committed manually, after the write, not automatically.**
Kafka's default auto-commit acknowledges messages as soon as they're
*received*, not once they're durably landed. If the process crashes between
receiving and writing, auto-commit would silently lose those events. This
pipeline commits only after `DeltaLakeWriter.write_batch()` succeeds.

**Why dedup keys on `(order_id, event_type)` instead of a Kafka offset.**
Offsets identify a message's position in a partition, not the business
entity it represents. Deduplicating on the actual business key means a
redelivered message, regardless of which offset it arrives at, is
correctly recognized as "already landed."

**Why one bad event doesn't fail the whole batch.** A single malformed or
rule-violating record dead-lettering itself, while the rest of the batch
proceeds, is what keeps a production stream flowing under real-world data
quality noise instead of blocking on every edge case.

## Stack

Python · Apache Kafka · kafka-python · Delta Lake (delta-rs) · pandas ·
pytest · Docker · GitHub Actions CI
