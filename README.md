# NexusFlow – Real-Time Distributed Data and ML Platform

NexusFlow processes a fictional e-commerce company's activity and transaction events in real time:
Kafka ingestion, Spark Structured Streaming into a Bronze/Silver/Gold Parquet lakehouse, dbt models
in PostgreSQL, a Feast feature store, scikit-learn models tracked in MLflow, FastAPI inference and
monitoring services, Airflow orchestration and a React dashboard.

> **Status: under construction (Phases 1–8 complete).** This README is expanded as each phase is
> implemented and verified. See [docs/implementation-plan.md](docs/implementation-plan.md) for the
> plan, the environment findings and the phase exit criteria, and
> [docs/design-decisions.md](docs/design-decisions.md) for decisions made so far.

## What works today

- Runs natively on one Windows machine, no Docker or admin rights: PostgreSQL, Kafka 3.9 (KRaft),
  Spark 4.2 (local mode) and a local Parquet lakehouse, managed by `python -m nexusflow.stack`
  ([design decision D14](docs/design-decisions.md)).
- Validated configuration (`nexusflow/config.py`) and an idempotent bootstrap
  (`python -m nexusflow.bootstrap`).
- A deterministic e-commerce event generator with fraud ground truth and configurable data faults,
  and Kafka ingestion with validation, de-duplication, a dead-letter queue and replay
  ([design decisions D6](docs/design-decisions.md)).
- Spark Structured Streaming into a Bronze/Silver/Gold lakehouse, with watermarking, late-event
  handling, quarantine, checkpoint recovery verified by a hard-kill test, and batch Gold datasets
  ([docs/data-engineering.md](docs/data-engineering.md)).
- Incremental, idempotent warehouse load into PostgreSQL; dbt staging/intermediate/marts/feature models
  with 59 tests including a point-in-time leakage check; data-quality gate; Prefect flows with retries,
  schedules and backfills ([docs/warehouse-and-orchestration.md](docs/warehouse-and-orchestration.md)).
- Feast feature store (PostgreSQL offline/online stores) with point-in-time training data; purchase-propensity
  and fraud models tracked in MLflow with champion/challenger promotion; fraud PR-AUC 0.870 on a
  time-based holdout ([docs/ml.md](docs/ml.md)).
- FastAPI service: analytics, predictions (Feast online features, champion models), model registry and
  promotion, live Kafka feed over WebSocket with real-time fraud scoring, data-quality and drift
  monitoring with alerts ([docs/api.md](docs/api.md), [docs/monitoring.md](docs/monitoring.md)).
- React dashboard with 18 pages in a black/green/red theme: business KPIs, live stream, fraud monitoring and
  scoring, model registry and drift, pipeline health, data quality, quarantine and alerts.
- Scripted 11-step end-to-end workflow (passes in 331 s) and failure scenarios for PostgreSQL, Kafka,
  model loading, bad-data surges and Spark crashes ([docs/reliability.md](docs/reliability.md)).

## Quick start (runs natively, no Docker)

Requirements: Python 3.12, Java 17+ (21 tested), PostgreSQL 13+ server binaries (only `initdb` and
`pg_ctl` are used; set `PG_BIN` if they are not under `C:\Program Files\PostgreSQL\<version>\bin`),
Node 20+ for the dashboard. No administrator rights are needed. See [docs/runbook.md](docs/runbook.md)
for details and troubleshooting.

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements/platform.lock.txt   # Linux/macOS: .venv/bin/pip
python scripts/init_env.py                     # .env with random local secrets
# Kafka 3.9.1 binaries into tools/kafka (see docs/runbook.md for the verified download)
.venv/Scripts/python -m nexusflow.stack init   # PostgreSQL cluster, Kafka storage, Spark connector jars
.venv/Scripts/python -m nexusflow.stack up core streaming
.venv/Scripts/python -m nexusflow.bootstrap    # databases and Kafka topics
.venv/Scripts/python -m nexusflow.stack status
```

| Service | Address |
|---|---|
| PostgreSQL | 127.0.0.1:15432 |
| Kafka | 127.0.0.1:19092 |
| Spark UI (while streaming runs) | http://127.0.0.1:14040 |

All state lives under `data/` (git-ignored): PostgreSQL cluster, Kafka logs, lakehouse, checkpoints,
MLflow artifacts, service logs (`data/run/*.log`). Stop everything with
`python -m nexusflow.stack down`; data is kept.
