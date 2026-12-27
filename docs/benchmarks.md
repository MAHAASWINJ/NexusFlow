# Benchmarks

## Live stream (version 3)

Real Wikimedia edits on 27 December 2026, 6.5 minutes, on the machine described below with 508 MB of RAM free and
no backfill running. `python benchmarks/live_latency.py`, raw result `benchmarks/results/live_latency.json`.
"Edit made" is Wikimedia's own timestamp, which has whole seconds, so the first row is accurate to about a second.

| From → to | Edits | p50 | p95 | p99 |
|---|---|---|---|---|
| Edit made → Kafka | 1,049 | 1.24 s | 2.33 s | 2.68 s |
| Edit made → prediction stored | 406 | 2.01 s | 3.45 s | 5.57 s |
| Edit made → Silver | 1,049 | 32.0 s | 46.3 s | 47.9 s |
| Scoring request alone | 406 | 173 ms | 256 ms | 1,372 ms |

- Silver waits for Spark's 30-second trigger; that is a setting, not a limit.
- While a history download and tests ran at the same time, edit → Silver rose to 40 / 81 / 102 s.
- The stream brought about 3 edits per second. This measures delay, not maximum throughput.

## Generated load (version 2)

The sections below were measured with the generator before the live source existed, and were not repeated for version 3.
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

## 6. End-to-end latency (U4, repeated in U8)

`benchmarks/latency.py`: 2,400 clean events at 20/s through the idempotent producer. Each event is
timed from when it was produced until it is readable in committed Silver, polled every second.
The streaming trigger is 30 s. Every run had 0 events missing. Raw results:
`benchmarks/results/latency.json`.

| Validation partitions | Runs | p50 (median of runs, range) | p95 (median of runs, range) |
|---|---|---|---|
| 12, one Python task per Kafka partition (before U4) | 3 | **95.9 s** (94.0–118.6) | **149.1 s** (128.5–168.1) |
| coalesced to Spark's default parallelism (U4, default) | 4 | **36.8 s** (36.5–39.0) | **50.8 s** (50.6–53.5) |

The coalesce cuts median latency by about 60%. What remains is mostly the 30 s trigger plus six
queries sharing one core.

## 7. Kafka failover (U8)

`benchmarks/compare.py failover`: a steady idempotent `acks=all` producer writes to the 3-broker
cluster (RF 3, min.insync 2) while the leader of partition 0 is killed without a clean shutdown.
3 runs:

| | Median | Range |
|---|---|---|
| New leader elected after the kill | 7.6 s | 7.2–8.5 s |
| Restarted broker back in every in-sync replica set | 8.2 s | 7.7–9.2 s |
| Slowest acknowledgement around the kill | 8.9 s | 8.4–10.1 s |
| Delivery errors | 0 | — |

Writes stall for about the election time and none are lost. The election time is set by the
controller noticing the dead broker (broker session timeout), not by data size.

## 8. Configuration comparisons (U8)

Run with `benchmarks/compare.py`. Each configuration ran 3 times on the same input; the tables give
the median and the range. Raw runs, including CPU and memory samples, are in
`benchmarks/results/comparisons.json`. Measured 2026-12-26 with about 1 GB of free RAM. Every broker
and worker shares this 4-core laptop, so the numbers show the **cost** of replication and
coordination on one machine. They do not show the gains of more machines.

### Spark: execution mode

The same bounded job as the streaming Silver step: Kafka → parse and validate (pandas UDF) →
de-duplicate → Parquet. 150,876 input records (150,000 business events):

| Master | Time (median, range) | Records/s (median) | Peak memory, driver + workers |
|---|---|---|---|
| `local[1]` | 30.6 s (30.6–46.2) | 4,925 | 1.5 GB |
| **`local[2]`** | **25.8 s** (21.3–28.2) | **5,840** | 1.6 GB |
| standalone, 2 workers × 1 core | 60.2 s (52.6–66.9) | 2,507 | 2.0 GB |
| `local[2]` without the coalesce | 46.7 s (46.7–49.8) | 3,232 | 1.8 GB |

- With two cores, `local[2]` is fastest.
- The standalone cluster is about 2.3 times slower on this machine. It pays for separate executor
  JVMs, Python workers in each, and shuffle over the network, but gains no extra hardware.
- Dropping the coalesce costs about 80% more time even on a bounded batch.
- On one machine, the cluster is for testing failure behaviour ([distributed.md](distributed.md)),
  not for speed.

### Kafka: brokers and acknowledgements

100,073 records (100,000 business events, serialized as the platform does) sent as fast as possible
with lz4, `linger.ms` 20 and 128 KB batches. Because the producer saturates, the delivery times
include waiting in its own send buffer. They are latencies at full load, not idle latencies. Every
run: 0 errors, 0 undelivered.

| Cluster | acks | Records/s (median, range) | Delivery p50 | Delivery p99 | Broker CPU (mean, % of one core) | Broker memory |
|---|---|---|---|---|---|---|
| 1 broker, RF 1 | 1 | 98,246 (59,643–116,738) | 16 ms | 47 ms | 161 % | 0.37 GB |
| 1 broker, RF 1 | all (idempotent) | 88,947 (55,954–91,220) | 526 ms | 596 ms | 107 % | 0.40 GB |
| 3 brokers, RF 3, min.insync 2 | 1 | 30,065 (21,059–37,205) | 24 ms | 115 ms | 540 % | 1.20 GB |
| 3 brokers, RF 3, min.insync 2 | all (idempotent) | 39,387 (37,810–39,700) | 1,290 ms | 1,869 ms | 283 % | 1.21 GB |

- **Replication 3 on one machine** cuts throughput to about a third and triples broker CPU and
  memory. All three brokers replicate every record on the same 4 cores and disk.
- **`acks=1` vs `acks=all`** on 3 brokers: the throughput difference is inside the run-to-run noise
  here; the first `acks=1` run was a cold start at 21,059/s. The p50 under saturation rises from
  about 24 ms to about 1.3 s, because each batch waits for two replicas.
- The platform keeps `acks=all` with idempotence. The cost is latency, not lost throughput, and it
  buys no loss when a broker fails (section 7).

## 9. Comparison with the Phase 9 baseline

`python benchmarks/run.py spark --sizes 100000` reran unchanged on 2026-12-26: `local[2]`, no
coalesce, the same code path as Phase 9.

| | Phase 9 | Rerun (U8) |
|---|---|---|
| Input records | 100,759 | 99,929 |
| Spark time | 41.0 s | 61.5 s |
| Records/s | 2,456 | 1,624 |
| Event generation (no Spark involved) | 8.4 s | 11.1 s |

The rerun is 50% slower in Spark and 32% slower in plain-Python generation, which shares no code
with Spark. That points to a more loaded machine: about 0.95 GB of free RAM against 1.6 GB in Phase
9, with Prefect, the API and PostgreSQL running. It is not a code regression. With the U4 coalesce
and the same `local[2]`, the comparable job ran at 5,840 records/s (section 8), more than twice the
Phase 9 rate despite the busier machine. Absolute numbers on this laptop move by tens of percent
with background load, so compare configurations measured in the same session, as sections 6–8 do.
