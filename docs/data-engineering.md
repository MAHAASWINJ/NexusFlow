# Data Engineering

How events move from Kafka into the Bronze, Silver and Gold layers, what each guarantee is, and how
it was verified. Every number here was measured on the development machine (Ryzen 5 PRO 2500U,
7 GB RAM, Spark in `local[1]` mode with a 768 MB driver). Phase 3 measurements were taken in
Docker; the platform has since moved to a native Windows runtime (design decision D14), where the
recovery tests were re-run; none is a production-scale claim.

## 1. Kafka topics

| Topic | Partitions | Key | Retention | Contents |
|---|---|---|---|---|
| `ecommerce.activity` | 6 | `customer_id` | 7 days | views, searches, cart and checkout events |
| `ecommerce.transactions` | 6 | `customer_id` | 7 days | orders, payments, cancellations, refunds |
| `ecommerce.dlq` | 3 | `event_id` | 30 days | rejected records with reasons and source coordinates |
| `ecommerce.labels` | 3 | `order_id` | 30 days | delayed fraud ground truth (for monitoring and training) |

Producer and consumer semantics are described in `docs/design-decisions.md` (D6).

### Event contracts (schema registry)

`contracts/events/ecommerce-event.v1.json` and `.v2.json` are JSON Schemas (draft 2020-12), one per
`schema_version`, generated from `nexusflow/events/schema.py` so the contract and the validation code
cannot drift (`python -m nexusflow.events.contracts build`). They describe the structure producers must
send: required fields (common and per event type), types, identifier patterns, enums and bounds. Rules
that depend on the clock or reference data (timestamp window, USD-equivalent amount limit) stay in
`nexusflow.events.validation`.

| Rule | Enforced by |
|---|---|
| Committed contract files equal the generator's output | `contracts check` (CI job *Event contracts*, `scripts/ci.py contracts`) |
| A published version only changes backward-compatibly: no new required field, no removed enum value, no narrowed type or bound, no removed property, `additionalProperties` never closed | `contracts compat --base <ref>` against the previous commit (push) or the target branch (pull request) |
| A published version is never deleted and always has a normalizer (`SUPPORTED_SCHEMA_VERSIONS`) | same |
| Breaking changes ship as a new version (as v2 did: nested `device`, `amount` as a decimal string) | review; the checker reports a new version as a first publication |
| Generated events of both versions satisfy their contract and pass validation; missing-field and invalid-amount faults are rejected by both | `tests/unit/test_contracts.py` |

Forward-compatibility changes (for example a new enum value, which old readers would reject) are
reported as notes, not failures. The contracts are not enforced at publish time: the generator injects
invalid records on purpose, and Spark's validation is the enforcement point that routes them to
quarantine and the DLQ.

## 2. Streaming pipeline

```mermaid
flowchart LR
  K1[(ecommerce.activity)] & K2[(ecommerce.transactions)] & K3[(ecommerce.labels)] --> BQ[bronze query]
  K1 & K2 --> SQ[silver query<br/>validate + dedup] & QQ[quarantine query]
  BQ --> B[(bronze/events<br/>by ingest_date)]
  SQ --> S[(silver/events<br/>by event_date)]
  QQ --> Q[(quarantine/events<br/>by batch_id)] & DLQ[(ecommerce.dlq)]
  S -->|file stream| G1[gold_metrics_1min] & G2[gold_product_5min] & G3[gold_customer_5min]
  S -->|batch| GB[gold_batch.py<br/>daily datasets]
  BQ & SQ & QQ & G1 & G2 & G3 -.progress.-> PG[(PostgreSQL<br/>monitoring.stream_progress)]
```

`streaming/jobs/stream_events.py` runs six queries in one Spark application, each with its own
checkpoint under the `spark-checkpoints` volume:

| Query | Source | Logic | Sink |
|---|---|---|---|
| `bronze` | Kafka (3 topics) | raw value and key, Kafka topic/partition/offset/timestamp | Parquet file sink, `ingest_date` partitions |
| `silver` | Kafka (ingest topics) | shared validator via `mapInPandas`; `dropDuplicatesWithinWatermark(event_id)` over 15 min of arrival time; lateness flags | Parquet file sink, `event_date` partitions |
| `quarantine` | Kafka (ingest topics) | records failing validation, with reasons | per-batch Parquet directory + DLQ topic |
| `gold_metrics_1min` | Silver file stream | 1-minute event-time windows, 10-minute watermark | Parquet, append mode |
| `gold_product_5min` | Silver file stream | 5-minute windows per product | Parquet, append mode |
| `gold_customer_5min` | Silver file stream | 5-minute windows per customer | Parquet, append mode |

Validation in Spark uses exactly the same function as the Kafka consumers
(`nexusflow.events.validation.validate`); the module is kept Python 3.10-compatible because the Spark
image ships Python 3.10.

### Event time vs processing time

- **Event time** (`event_timestamp`, set by the source) drives the Gold windows. A window is written
  once the watermark (max event time − 10 minutes) passes its end, so Gold rows are final but lag
  real time by at least 10 minutes.
- **Arrival time** (Kafka timestamp) drives Silver de-duplication, so late events are never dropped
  from Silver. Silver records `lateness_seconds` and `is_late` (arrived > 10 minutes after the event).
- **Processing time** metrics (rows per second, batch duration, state size, rows dropped by the
  watermark) are written per micro-batch to `monitoring.stream_progress`.

Late events are therefore kept in Silver and counted, but excluded from the Gold window they missed.
In a test run, the Gold queries reported 32 (1-minute metrics), 2,092 (product) and 4,417 (customer)
rows dropped by the watermark, almost all from a burst whose events were an hour old on arrival.

### Delivery semantics

| Layer | Guarantee | Mechanism |
|---|---|---|
| Producer → Kafka | at least once, no duplicates from producer retries | `enable.idempotence=true`, `acks=all` (`nexusflow/kafka/producer.py`); application-level resends can still duplicate |
| Kafka → Bronze/Silver/Gold | each committed micro-batch appears exactly once **to readers that honour the commit log** | Kafka offsets in the checkpoint; Spark file sink `_spark_metadata` log |
| Silver de-duplication | duplicates of an `event_id` arriving within 15 minutes are removed | streaming state (RocksDB) in the checkpoint |
| Quarantine Parquet | exactly once | per-batch directory overwritten on retry |
| DLQ copy from Spark | at least once | Kafka sink inside `foreachBatch` |
| Lakehouse → warehouse (`raw.events`) | each committed file loaded once; one row per `event_id` | `raw.load_manifest` row in the same transaction as the file's rows; `INSERT ... ON CONFLICT (event_id)` |

Files written by an attempt that failed before committing can remain in a table directory but are
not listed in `_spark_metadata`. Spark readers honour the log automatically; outside Spark, use
`nexusflow.lake.read_table`, which reads the log instead of listing the directory. A naive directory
listing (for example `pyarrow.dataset` on the folder) can see partial batches.

Not claimed: end-to-end exactly-once for duplicates older than 15 minutes (for example a Bronze
replay into the live topics). Those are removed by the warehouse upsert on `event_id` (Phase 4).

## 3. Lakehouse layout

```
data/lake/
  bronze/events/ingest_date=YYYY-MM-DD/          raw records + Kafka metadata (+ _spark_metadata)
  silver/events/event_date=YYYY-MM-DD/           canonical, validated, de-duplicated events
  quarantine/events/batch_id=N/                  rejected records with reasons and raw payload
  gold/metrics_1min/window_date=…/               streaming, event-time windows
  gold/product_activity_5min/window_date=…/
  gold/customer_activity_5min/window_date=…/
  gold/daily_revenue/event_date=…/               batch (gold_batch.py)
  gold/product_performance/event_date=…/
  gold/customer_activity/event_date=…/
  gold/conversion_funnel/event_date=…/
  gold/payment_analytics/event_date=…/
  gold/fraud_statistics/event_date=…/
  gold/customer_purchase_behaviour/snapshot_date=…/
```

**Partitioning.** Bronze is partitioned by arrival date (what replay and retention need), Silver and
the daily Gold datasets by event date (what analytical queries filter on), streaming Gold by window
date. Partition keys are dates only: finer keys (hour, event type) would multiply small files at this
data volume.

**Small files.** Streaming sinks write one file per partition per micro-batch (`coalesce(1)`, 30 s
trigger), roughly 2,900 files per day per partition at a steady trickle. Spark's file sink cannot be
compacted in place without rewriting its commit log, and a table format such as Delta Lake or Iceberg
was deliberately not added (see `docs/design-decisions.md`, D11). Instead, analytical consumers read
the batch Gold datasets, which are written as one file per partition, and Silver is read through
`gold_batch.py` and the warehouse load, not by dashboards directly.

**Traceability.** Every Silver and quarantine row carries `source_topic`, `source_partition` and
`source_offset`, which identify the exact Bronze record (and Kafka message) it came from.

## 4. Batch Gold datasets

`streaming/jobs/gold_batch.py` (Spark batch) recomputes the requested event dates from Silver and
overwrites only those partitions (dynamic partition overwrite), so reruns and backfills are
idempotent. Verified by running it twice and comparing every dataset: identical.

| Dataset | Grain | Notes |
|---|---|---|
| `daily_revenue` | date | gross revenue, refunds, net revenue, orders created/paid/cancelled, AOV |
| `product_performance` | date × product | views, unique viewers, cart additions/removals; purchases are attributed to units added in sessions that paid, because orders carry no line items |
| `customer_activity` | date × customer | sessions, funnel counts, spend, countries and devices seen |
| `conversion_funnel` | date | sessions reaching each stage and stage-to-stage rates |
| `payment_analytics` | date × method × country | attempts, failures by reason, failure rate, revenue |
| `fraud_statistics` | date × country × device | payments joined with the latest fraud label per order |
| `customer_purchase_behaviour` | customer snapshot | orders, spend, AOV, recency, frequency |

Dynamic partition overwrite on S3 is not atomic: if a run is killed between deleting a partition and
committing its replacement, that partition is missing until the next run. The data is fully
recomputable from Silver, and Airflow retries the task (Phase 4).

## 5. Replay

| Need | Tool |
|---|---|
| Re-read recent history (within Kafka retention) | `reset_group_to_timestamp` |
| Repair and resend rejected records | `replay_dlq` |
| History older than retention | `replay_bronze`, to `ecommerce.replay.*` topics by default; live topics only with `allow_live_topics=True` |

## 6. Verification

| Test | Result |
|---|---|
| Full-lake reconciliation after an **unplanned** Docker crash during streaming | 34,859 Kafka records = 34,859 Bronze rows (no duplicate offsets); Silver = 33,701 unique valid events exactly; quarantine = 490 invalid records exactly |
| `test_streaming_recovery.py`: SIGKILL of the Spark container mid-batch during a 12,000-event burst with faults | passed: no record lost or duplicated in the committed Bronze, Silver and Quarantine output (read through Spark's commit log); recovered in 129 s |
| `test_bronze_replay.py` | one day of Bronze republished byte-for-byte; live-topic replay refused without the flag |
| Unit tests for the Spark transform | one output row per input, reasons and raw payload kept, v2 normalized |
| First load of 19,898 records | Bronze, Silver (19,246), quarantine (290) and duplicates (362) reconcile exactly |

## 7. Running it

```bash
python -m nexusflow.stack up core streaming             # PostgreSQL, Kafka + Spark streaming
python -m nexusflow.events.publish --mode realtime --rate 15 --duration 600
python -m streaming.jobs.gold_batch                     # batch Gold datasets (Spark batch)
```

Spark UI: http://127.0.0.1:14040 while the streaming job runs.
