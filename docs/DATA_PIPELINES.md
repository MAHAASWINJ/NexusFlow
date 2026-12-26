# Data pipelines

This page is the map of how data moves through NexusFlow and how to run each stage. The details are in
[data-engineering.md](data-engineering.md) (Kafka, streaming, lakehouse, replay) and
[warehouse-and-orchestration.md](warehouse-and-orchestration.md) (load, dbt, quality, Prefect). The
generated, table-level lineage is in [lineage.md](lineage.md).

```mermaid
flowchart LR
  G[Generator] -->|idempotent producer| K[(Kafka topics)]
  K --> S[Spark streaming<br/>Bronze · Silver · Quarantine · Gold]
  S --> L[(Parquet lake<br/>data/lake)]
  S -. invalid .-> DLQ[(DLQ topic)]
  L -->|incremental load| R[(PostgreSQL raw)]
  R -->|quality gate| D[dbt: staging → marts → features]
  D --> F[Feast] --> M[ML training and serving]
  D --> A[API and dashboard]
```

## Stages

| Stage | What it does | Run it | Guarantee | Verified by |
|---|---|---|---|---|
| Generate | Sessions of browse, cart, checkout and payment events for 2,000 customers, with fraud ground truth and injected faults (duplicates, missing fields, invalid amounts and timestamps, late and out-of-order events, schema v2) | `python -m nexusflow.events.publish --mode backfill\|realtime\|burst` | deterministic for a given `--seed` | `tests/unit/test_generator.py` |
| Contracts | JSON Schema per event version; CI rejects incompatible changes | `python -m nexusflow.events.contracts check` | v1 and v2 stay readable | `tests/unit/test_contracts.py`, CI |
| Ingest | Kafka topics `ecommerce.activity`, `.transactions`, `.labels`, `.dlq`, keyed by customer | `python -m nexusflow.bootstrap` creates them | at least once, idempotent producer, `acks=all` | `tests/integration/test_kafka_pipeline.py` |
| Stream | Spark Structured Streaming: Bronze (raw), Silver (validated, de-duplicated on `event_id`, 10-minute watermark), Quarantine (every rejection reason), three Gold windows | `python -m nexusflow.stack up streaming` | committed output exactly once (checkpoints and file-sink log) | `tests/integration/test_streaming_recovery.py` (hard kill: nothing lost or duplicated) |
| Load | New lake files into `raw.events` (upsert on `event_id`), labels and quarantine; a manifest makes reruns load nothing twice | `python -m orchestration.flows warehouse_pipeline` | idempotent | `tests/integration/test_warehouse.py` |
| Quality gate | Freshness, invalid rate (1 h and 24 h), required fields, payment integrity, lateness, volume; a failure stops the pipeline before dbt | same flow | — | `tests/integration/test_warehouse.py` |
| Transform | dbt: 21 models (staging, intermediate, marts, point-in-time feature tables), 59 tests including a leakage check | same flow, or `python -m nexusflow.warehouse.dbt build` | — | dbt tests |
| Gold batch | Daily KPI datasets rebuilt by partition | same flow | idempotent rebuild | — |
| Replay | Rewind a consumer group to a time; repair and republish DLQ records; rebuild from Bronze | `nexusflow/kafka/replay.py`, `tests/integration/test_bronze_replay.py` | — | integration tests |

Prefect runs the flow every hour when orchestration is up (`python -m nexusflow.stack up
orchestration`, UI at http://127.0.0.1:14200), with retries and timeouts. A date range can be
reprocessed with `python -m orchestration.flows backfill 2026-12-01 2026-12-07` (Gold partitions, then a full dbt rebuild).

## Example: follow one day of data

```bash
python -m nexusflow.events.publish --mode backfill --days 1 --rate 0.3 --seed 11   # publish
python -m nexusflow.stack logs spark-streaming -n 20                               # micro-batches
python -m orchestration.flows warehouse_pipeline                                   # load, check, transform
```

Then on the dashboard:
- **Pipeline health** shows Kafka throughput, Spark lag and batch durations.
- **Data quality** shows the checks.
- **Quarantine** shows every rejected record, with its reasons and Kafka coordinates.
- **Revenue** shows the day; click a bar for its orders.

## Measured

| | Result |
|---|---|
| End-to-end latency, producer → committed Silver, p50 | 36.8 s (30 s trigger, one Spark core) |
| Ingestion (generator + producer) | 10,490 records/s, 0 undelivered (10.8 million records) |
| Spark batch, 150,876 records, `local[2]` | 25.8 s |

Methods, ranges and raw results: [benchmarks.md](benchmarks.md).
