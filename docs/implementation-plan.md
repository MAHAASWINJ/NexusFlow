# NexusFlow – Implementation Plan

Status: this is the original Phase 1 plan. **The runtime has since changed:** at the project owner's
request the platform no longer uses Docker. PostgreSQL, Kafka and Spark run as native Windows processes,
the lakehouse lives on the local file system, and Prefect replaces Airflow (design decisions D14 and D15;
operating instructions in `docs/runbook.md`). Sections 3–5 below describe the container plan and are kept
for the record.

## 1. Development environment (inspected 2026-12-25)

| Item | Finding | Consequence |
|---|---|---|
| CPU | AMD Ryzen 5 PRO 2500U, 4 cores / 8 threads | Spark runs in `local[2]` mode; no multi-node cluster |
| RAM | 7 GB total, ~0.9 GB free with the usual desktop apps open | The full stack cannot run at once (see §3) |
| Disk | C: **0 GB free**, D: 66 GB free, E: 112 GB free | Repo on `E:\NexusFlow`; Docker data already on D: |
| Docker | Docker Desktop 29.7.2, Compose v5.4.0, engine verified with a test container | Docker is the runtime for Kafka, Spark, Airflow, MLflow, MinIO, PostgreSQL |
| Docker memory | 3.3 GB (WSL 2 VM), ~0.4 GB already used by other projects' containers | Services are grouped into Compose profiles |
| Local tools | Python 3.12, Java 21, Node 24, Git 2.55 | Unit tests and the frontend build run natively; Kafka/Spark/dbt/Airflow/MLflow/Feast are not installed on the host |
| Ports already taken | 5173, 5432, 5433, 6379, 8000, 8080, 9000, 9001 | NexusFlow uses its own port range (§4) |

## 2. Architecture

```mermaid
flowchart LR
  GEN[Event generator] -->|produce, idempotent| K[(Kafka)]
  K --> SS[Spark Structured Streaming]
  SS -->|raw| B[(Bronze Parquet<br/>MinIO)]
  SS -->|validated, deduplicated| S[(Silver Parquet<br/>MinIO)]
  SS -->|invalid| Q[(Quarantine + DLQ topic)]
  SS -->|windowed metrics| G[(Gold streaming metrics)]
  S -->|Airflow: incremental load| PG[(PostgreSQL warehouse)]
  PG --> DBT[dbt: staging → intermediate → marts → feature tables]
  DBT --> FEAST[Feast: offline + online features]
  FEAST --> TRAIN[Training: scikit-learn] --> MLF[MLflow tracking + registry]
  MLF --> API[FastAPI: predictions, analytics, monitoring]
  FEAST --> API
  K -->|live consumer| API
  API -->|REST + WebSocket| UI[React dashboard]
  AF[Airflow] -.orchestrates.-> DBT & FEAST & TRAIN & MON[Data + model monitoring]
```

Responsibilities are split as the brief requires: Spark is the only continuously running processor;
Airflow runs scheduled batch work (quality checks, warehouse loads, dbt, feature materialization,
training, evaluation, registration, backfills, monitoring reports).

### Key design decisions (details in `docs/design-decisions.md` as they are implemented)

- **Topics:** `ecommerce.activity` (browse/cart/checkout events, 6 partitions, keyed by `customer_id`),
  `ecommerce.transactions` (orders, payments, refunds, 6 partitions, keyed by `customer_id`),
  `ecommerce.dlq` (rejected records with error reason), `ecommerce.labels` (delayed fraud and purchase
  labels, used for model-performance monitoring once they "arrive").
- **Delivery semantics (to be verified, not assumed):** idempotent producer (at-least-once into Kafka,
  no producer-side duplicates on retry); Spark reads with checkpoints and writes each micro-batch to a
  path derived from the batch id, so a replayed batch overwrites instead of appending; Silver
  deduplicates on `event_id` within the watermark; warehouse loads upsert on `event_id`. The end-to-end
  claim will be "at-least-once delivery with idempotent sinks", and only after the restart test passes.
- **Event time vs processing time:** every record carries `event_timestamp` (from the source) and
  `ingestion_timestamp` (producer) plus `processed_at` (Spark). Windowed business metrics use event
  time with a watermark; throughput and lag metrics use processing time. The UI labels which is which.
- **Lakehouse layout:** `s3a://nexusflow-lake/{bronze,silver,quarantine,gold}/<dataset>/event_date=YYYY-MM-DD/`.
  Streaming triggers every 30 s to limit small files; a daily Airflow compaction task rewrites a
  day's files into ~128 MB targets.
- **Warehouse + dbt:** Silver is loaded incrementally into PostgreSQL (`raw` schema); dbt builds
  `staging`, `intermediate`, `marts` (facts, dimensions, analytics) and point-in-time feature tables.
- **Feature store:** Feast with the PostgreSQL offline store (point-in-time joins over the dbt feature
  tables, which prevents label leakage) and the PostgreSQL online store (no extra Redis). Training
  and inference read the same feature views.
- **Models:** purchase prediction (logistic regression / random forest / gradient boosting, compared
  in MLflow) and fraud detection (random forest classifier + isolation forest baseline, evaluated with
  precision, recall, F1, PR-AUC). Synthetic labels come from the generator's ground truth; their
  limitations are documented.
- **Registry and promotion:** MLflow model registry with aliases (`champion`, `challenger`); the API
  loads the version behind `champion` and the UI can promote another version.
- **Drift:** PSI per feature and on the prediction distribution against the training reference, plus
  a KS test for continuous features; thresholds configurable; alerts stored and shown. Data drift,
  prediction drift and performance degradation (needs labels) are reported separately.

## 3. Memory budget and Compose profiles

| Service | Profile | Est. memory |
|---|---|---|
| PostgreSQL 16 | core | ~100 MB |
| MinIO | core | ~150 MB |
| Kafka 3.9 (KRaft, single broker) | core | ~700 MB |
| MLflow server | core | ~250 MB |
| FastAPI + Feast | core | ~300 MB |
| React (nginx) | core | ~20 MB |
| Spark Structured Streaming (`local[2]`) | streaming | ~1.2 GB |
| Event generator | streaming | ~80 MB |
| Airflow standalone (LocalExecutor) | orchestration | ~1.2 GB |

`core` ≈ 1.5 GB, `core + streaming` ≈ 2.8 GB, all three ≈ 4–4.5 GB. With 3.3 GB available, the
default local mode runs `core + streaming`; Airflow runs its batch DAGs with streaming paused, or the
whole stack runs together if Docker's memory is raised (the trade-off is a slower Windows desktop).
This is a reduced-scale local mode and is documented as such.

## 4. Ports (chosen to avoid ones already in use)

| Service | Host port |
|---|---|
| PostgreSQL | 15432 |
| Kafka (external listener) | 19092 |
| MinIO API / console | 19000 / 19001 |
| MLflow | 15000 |
| Airflow web UI | 18080 |
| Spark UI | 14040 |
| FastAPI | 18000 |
| React dashboard | 15173 |

## 5. Pinned versions (confirmed against package indexes / image registries before use)

Kafka `apache/kafka:3.9.1` · Spark `3.5.x` with `spark-sql-kafka-0-10_2.12` and `hadoop-aws` ·
PostgreSQL `16-alpine` (already cached locally) · MinIO (dated release tag) · Airflow `2.10.x` ·
dbt-core / dbt-postgres `1.9.x` · Feast (latest release supporting Python 3.12 and the PostgreSQL
stores) · MLflow `2.22.x` · scikit-learn `1.6.x` · FastAPI `0.115.x` · React 18 + TypeScript + Vite +
Tailwind 3 + Recharts 2. Exact versions are recorded in the lock/requirements files and
`docs/design-decisions.md` once each is installed and tested.

## 6. Phases and exit criteria

| Phase | Scope | Exit criteria (verified by running, not by file existence) |
|---|---|---|
| 1 | Environment, architecture, repo skeleton | This plan; repo initialized; Compose skeleton validates |
| 2 | Generator, Kafka topics, producer/consumer, validation, DLQ, replay | Events with injected faults reach Kafka; invalid ones land in DLQ; tests pass against a real broker |
| 3 | Spark streaming, Bronze/Silver/Gold, watermarking, checkpoints | Duplicates/late/invalid handled as specified; restart test shows no lost or double-counted records |
| 4 | Warehouse load, dbt models and tests, Airflow DAGs | `dbt build` passes on real processed data; DAG runs succeed and retries are exercised |
| 5 | Feast, both ML pipelines, MLflow registry | Point-in-time features; real metrics logged; models registered and promotable |
| 6 | FastAPI services, data quality + drift monitoring | Endpoints return real data; drift alerts fire on an injected shift |
| 7 | React dashboard (18 pages), live updates | Every page renders real API data, with loading/empty/error/disconnected states |
| 8 | End-to-end workflow, reliability tests | Scripted run of the 11-step workflow passes; failure scenarios tested |
| 9 | Benchmarks, documentation, screenshots | Measured results with hardware and method recorded; docs match the implementation |

**Completion (2026-12-26):** all nine phases are implemented and verified; see the README for the
results and `docs/reliability.md` / `docs/benchmarks.md` for the measurements behind the exit criteria.

## 7. Dashboard visual direction (requested by the project owner)

Dark theme built on **black, green and red**: near-black surfaces, green as the primary accent
(healthy states, positive trends, primary actions, the main chart series), red for alerts, failures,
fraud and negative trends. Neutral greys carry text and borders; any extra chart colours are muted so
green and red keep their meaning. Text and status colours must keep WCAG AA contrast on black, and
status is never conveyed by colour alone (icons and labels too, for colour-blind users).

## 8. Known constraints up front

- Single machine, single Kafka broker (replication factor 1): no broker fault tolerance.
- Spark local mode: demonstrates Structured Streaming semantics, not cluster scaling.
- 10 M-event benchmarks may not fit in memory or time here; if attempted and they fail, the report
  says why.
- All data is synthetic and deterministic for a given seed; models are demonstrations only.
