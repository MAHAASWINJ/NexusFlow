# Benchmarks (Phase 9)

Measured on 2026-12-26. Raw results: `benchmarks/results/benchmarks.json` (written by
`benchmarks/run.py`), `benchmarks/results/e2e.json`, `benchmarks/results/reliability.json`.
Nothing here is extrapolated: every number comes from a run on this machine.

## Machine and method

| | |
|---|---|
| CPU | AMD Ryzen 5 PRO 2500U (4 cores / 8 threads, laptop, 2017) |
| RAM | 7 GB, of which about 1.6 GB was free during the benchmarks (desktop apps open) |
| Disk | data on E: (internal SSD) |
| OS / runtime | Windows 10 (19045), Python 3.12, Java 21, everything native (no containers) |
| Versions | Kafka 3.9.1, PySpark 4.2.1, confluent-kafka 2.16.2, PostgreSQL 13.23, Feast 0.68, MLflow 3.18, FastAPI 0.165 |

- **Producer and Spark benchmarks** ran against a separate, throwaway Kafka broker (same version and
  settings, own port and data directory), deleted afterwards, so the platform's topics were not touched.
- During producer, validation and Spark runs, the platform's own Spark job and orchestration were
  stopped so the benchmark had the CPU to itself; PostgreSQL, Kafka and the API stayed up.
- Throughput = records ÷ wall-clock time of the whole step (including event generation where stated).

## 1. Event generation + ingestion into Kafka

Generator (sessions, faults, fraud) → JSON → idempotent producer (`acks=all`, LZ4), one Python process.

| Business events | Records produced (incl. labels, duplicates) | Time | Throughput | Undelivered | Process peak memory | Kafka disk |
|---|---|---|---|---|---|---|
| 100,000 | 101,462 | 11.4 s | 8,872 records/s | 0 | 42 MB | 495 MB* |
| 1,000,000 | 1,045,384 | 125.5 s | 8,332 records/s | 0 | 70 MB | +158 MB |
| **10,000,000** | **10,766,834** | **1,026 s (17 min)** | **10,490 records/s** | **0** | **77 MB** | **+1,546 MB** |

\* Kafka pre-allocates 10 MB index files per partition, and Windows does not store them sparsely,
so the first run's disk figure is mostly fixed overhead for 24 partitions.

The generator, not Kafka, is the bottleneck: one Python thread builds every session and record.
Memory stays flat with size because events stream straight to the producer.

## 2. Validation

Parsing JSON and applying the shared validation rules (the same code the Kafka consumer and Spark use),
single thread: **1,014,592 records in 34.1 s = 29,749 records/s** (1,000,868 valid).

## 3. Spark processing (batch over Kafka)

Bounded Spark read of the ingest topics → shared validation in `mapInPandas` → de-duplication on
`event_id` → Parquet, `local[2]` with a 1 GB driver:

| Input records | Silver rows written | Time | Throughput |
|---|---|---|---|
| 100,759 | 97,431 | 41.0 s | 2,456 records/s |
| 1,115,671 | 1,078,760 | 97.5 s | 11,443 records/s |

Fixed costs (JVM start, Python worker start-up, job planning) dominate the small run. 10 million
records were not run through Spark: holding them in a second Kafka broker alongside Spark's 1 GB
driver and the running platform did not fit in this machine's free memory, so that size is reported
as not measured rather than estimated. The streaming job, which shares one or two cores across six queries
(including the slowest, Quarantine), processed the 205,000-record backfill in about 8 minutes;
see `docs/data-engineering.md`.

## 4. API latency (300 requests per case, persistent HTTP connections)

| Endpoint | Concurrency | p50 | p95 | p99 | Throughput |
|---|---|---|---|---|---|
| `POST /api/v1/predict/fraud` | 1 | 129 ms | 184 ms | 229 ms | 7.2 req/s |
| | 4 | 517 ms | 595 ms | 1,344 ms | 7.5 req/s |
| `GET /api/v1/predict/purchase/{id}` | 1 | 95 ms | 118 ms | 151 ms | 10.3 req/s |
| | 4 | 337 ms | 411 ms | 1,123 ms | 11.2 req/s |
| `GET /api/v1/analytics/overview` | 1 | 11.5 ms | 14.3 ms | 15.8 ms | 78 req/s |
| | 4 | 16.9 ms | 21.8 ms | 472 ms | 170 req/s |

Prediction throughput does not grow with concurrency: each prediction does a Feast online lookup
(registry and PostgreSQL round trips), and those calls are serialized by a lock because the Feast
client is not documented as thread-safe. Analytics queries scale with concurrency. Running several
API worker processes, or replacing Feast's lookup with a direct query of its online table, would
raise prediction throughput; neither was needed for this demonstration. Measuring with a new HTTP
connection per request added about 330 ms per call on this machine, so persistent connections were
used, as a real client would.

## 5. Pipeline and reliability timings

| | Result |
|---|---|
| End-to-end workflow (11 steps, 6,000 fresh events, including retraining) | 331 s |
| Warehouse load of the 14-day backfill (198,017 events, 11,954 labels) | 26 s |
| dbt build on 250,000 events (21 models, 59 tests) | 28.5 s |
| Feast materialization | 17 s |
| Training both models (5 candidates) | 111 s |
| Spark hard-kill recovery (12,000-event burst) | 143 s, no record lost or duplicated in the committed output |
| Failure scenarios | 4/4 pass; see `docs/reliability.md` |
| Memory with everything running (from `stack status`) | Kafka ~200–350 MB, Spark streaming ~0.75–1.3 GB, API ~0.3 GB, Prefect + flows ~0.3 GB, PostgreSQL ~0.1 GB |
