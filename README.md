# NexusFlow – Real-Time Distributed Data and ML Platform

[![CI](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/ci.yml)

NexusFlow processes a fictional e-commerce company's activity and transaction events in real time and
turns them into analytics, machine-learning predictions and monitoring, end to end on one machine:

**Kafka** ingestion with validation and a dead-letter queue → **Spark Structured Streaming** into a
Bronze/Silver/Gold **Parquet lakehouse** → incremental load into **PostgreSQL** and **dbt** models with
tests → **Feast** feature store → **scikit-learn** models tracked and registered in **MLflow** →
**FastAPI** serving and monitoring → a **React** dashboard, orchestrated by **Prefect**.

Everything runs natively on Windows: no Docker, no WSL, no administrator rights.

![Overview](docs/screenshots/overview.png)

## Architecture

```mermaid
flowchart LR
  GEN[Event generator<br/>faults + fraud ground truth] -->|idempotent producer| K[(Kafka 3.9<br/>KRaft)]
  K --> SS[Spark Structured Streaming<br/>6 queries, checkpoints]
  SS --> B[(Bronze)] & S[(Silver<br/>validated, de-duplicated)] & Q[(Quarantine + DLQ)]
  S --> G[(Gold: event-time windows<br/>+ daily batch datasets)]
  S & Q -->|incremental, idempotent| PG[(PostgreSQL warehouse)]
  PG --> DBT[dbt: staging → marts → features<br/>59 tests]
  DBT --> F[Feast offline + online store]
  F --> ML[Training: purchase propensity, fraud<br/>MLflow tracking + registry]
  ML --> API[FastAPI: analytics, predictions,<br/>registry, monitoring]
  F --> API
  K -->|live consumer, real-time fraud scoring| API
  API -->|REST + WebSocket| UI[React dashboard, 18 pages]
  P[Prefect] -.schedules + retries.-> PG & DBT & F & ML & MON[Data quality + drift]
```

More views (event sequence, deployments, data model, ML lifecycle, security, failure and recovery):
[docs/architecture.md](docs/architecture.md). Decisions: [docs/adr](docs/adr/README.md).

## What it does

| Area | Highlights | Details |
|---|---|---|
| Ingestion | Deterministic session-based generator with fraud ground truth and injected faults (duplicates, missing fields, invalid amounts and timestamps, late and out-of-order events, a second schema version); idempotent producer, validating consumer, DLQ with reasons, replay from Kafka, DLQ and Bronze | [design decisions D6](docs/design-decisions.md) |
| Streaming lakehouse | Bronze/Silver/Quarantine/Gold queries with independent checkpoints, de-duplication, 10-minute watermark, late-event flags, per-batch progress in PostgreSQL; hard-kill test shows no record lost or duplicated in the committed output | [data-engineering.md](docs/data-engineering.md) |
| Warehouse | Incremental load with a manifest (reruns load nothing twice), upsert on `event_id`; dbt staging, intermediate, marts and point-in-time feature tables; 59 tests including a leakage check | [warehouse-and-orchestration.md](docs/warehouse-and-orchestration.md) |
| Orchestration | Prefect flows: hourly load → quality gate → dbt → Gold, daily training, hourly feature materialization, monitoring every 30 minutes, parameterized backfills; retries verified | same |
| ML and MLOps | Feast (PostgreSQL offline/online stores); purchase propensity and fraud detection (3 supervised candidates each, plus an isolation-forest baseline) on time-based holdouts; training config files with seeds, dataset versions (content hash, rows, time range), calibration (Brier, reliability curve), fraud scenario metrics; gated champion/challenger promotion, rollback with champion history; training-serving consistency test | [ml.md](docs/ml.md) |
| Serving and monitoring | Predictions from Feast online features; real-time scoring of every payment on the stream; PSI/KS data drift, prediction drift, live fraud precision/recall once labels arrive; data-quality checks and alerts | [api.md](docs/api.md), [monitoring.md](docs/monitoring.md) |
| Data contracts and lineage | Versioned JSON Schema event contracts with a backward-compatibility gate in CI; generated lineage graph from Kafka topics to API endpoints (dbt manifest + Feast + pipeline stages); measured end-to-end latency | [data-engineering.md](docs/data-engineering.md), [lineage.md](docs/lineage.md) |
| Security | JWT sign-in with roles (viewer, analyst, admin), scrypt password hashing, rate limiting, audit log, security headers; automated security tests | [security.md](docs/security.md) |
| Observability | Prometheus metrics from every component (Kafka, Spark lag, PostgreSQL, API latency, predictions, drift, data quality, CPU/memory), 14 unit-tested alert rules verified against induced failures, provisioned Grafana dashboard | [observability.md](docs/observability.md) |
| CI/CD | GitHub Actions: format, lint, mypy, unit + integration tests (PostgreSQL and Kafka containers), coverage, dependency audits, dashboard build, dbt parse, Docker image; approval-gated image release | [ci.md](docs/ci.md) |
| Dashboard | 18 pages, black/green/red theme, live updates over WebSocket, loading/empty/error/disconnected states; date ranges, chart-to-orders drill-down, Kafka throughput and Spark lag history, batch durations, failure/recovery timeline, model version comparison; DevTools-driven smoke test of every page in CI | [api.md](docs/api.md#dashboard) |
| Distributed profile | 3-broker KRaft cluster (replication 3, min.insync 2) and Spark standalone master + 2 workers, natively or with Docker Compose; broker-kill and worker-kill tests (no loss, no duplicates, task retry), run in CI | [distributed.md](docs/distributed.md) |
| AWS (Terraform, not deployed) | Modules for S3 lake + Glue catalog, MSK, RDS PostgreSQL, ECS Fargate behind an HTTPS ALB with WAF, per-service IAM roles, Secrets Manager, KMS, CloudWatch alarms; dev and prod environments; cost estimate; deploy/teardown scripts; fmt, validate, tflint and checkov in CI | [aws.md](docs/aws.md) |
| Reliability | 11-step end-to-end script; failure scenarios for PostgreSQL, Kafka, model loading, bad-data surges and Spark crashes | [reliability.md](docs/reliability.md) |

## Results (measured on a 4-core laptop, 7 GB RAM; see [benchmarks.md](docs/benchmarks.md))

| | Result |
|---|---|
| Fraud model (time-based holdout, 2.8 % fraud) | PR-AUC **0.902**, precision 0.77, recall 0.84, calibration error 0.015 (isolation-forest baseline: 0.356) |
| Purchase-propensity model | ROC-AUC 0.833, PR-AUC 0.958 at an 82 % base rate, calibration error 0.040 |
| End-to-end workflow, 11 steps | **passed in 331 s** |
| Spark crash mid-batch | no record lost or duplicated in the committed Bronze, Silver and Quarantine output (read through Spark's commit log); recovered in 143 s |
| Failure scenarios | 4/4 pass (PostgreSQL down, Kafka down while producing, model unloadable, bad-data surge) |
| Ingestion throughput (generator + idempotent producer) | **10.77 million records in 17 min** (10,490 records/s), 0 undelivered, 77 MB peak memory |
| Spark processing (validate, de-duplicate, write Parquet; 2 cores) | 1.12 million records in 97.5 s (11,443 records/s) |
| End-to-end latency, producer → committed Silver (p50, 3–4 runs each) | **36.8 s**, down from 95.9 s before validation was coalesced |
| Kafka broker failover (3 brokers, RF 3, acks=all) | new leader in 7.6 s, 0 records lost or duplicated (30,000-record kill test) |
| Configuration comparisons | Spark local[1]/local[2]/standalone, Kafka 1 vs 3 brokers × acks: [benchmarks.md §8](docs/benchmarks.md#8-configuration-comparisons-u8) |
| API latency, p50 | analytics 11.5 ms; fraud scoring 129 ms (Feast online lookup + model) |

## Quick start

Requirements: Python 3.12, Java 17+ (21 tested), PostgreSQL 13+ server binaries (only `initdb` and
`pg_ctl` are used; set `PG_BIN` if they are not under `C:\Program Files\PostgreSQL\<version>\bin`),
Node 20+ for the dashboard. Details and troubleshooting: [docs/runbook.md](docs/runbook.md).

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements/platform.lock.txt
python scripts/init_env.py                          # .env with random local secrets
# Kafka 3.9.1 into tools/kafka (verified download steps in docs/runbook.md)
.venv/Scripts/python -m nexusflow.stack init        # PostgreSQL cluster, Kafka storage, Spark jars
.venv/Scripts/python -m nexusflow.stack up core streaming
.venv/Scripts/python -m nexusflow.bootstrap         # databases and Kafka topics

# history, then the batch side
.venv/Scripts/python -m nexusflow.events.publish --mode backfill --days 14 --rate 0.3
.venv/Scripts/python -m orchestration.flows warehouse_pipeline
.venv/Scripts/python -m nexusflow.features.store apply && .venv/Scripts/python -m nexusflow.features.store materialize
.venv/Scripts/python -m nexusflow.ml.train_purchase && .venv/Scripts/python -m nexusflow.ml.train_fraud

# dashboard and live traffic
cd frontend && npm install && npm run build && cd ..
.venv/Scripts/python -m nexusflow.stack up app orchestration
.venv/Scripts/python -m nexusflow.events.publish --mode realtime --rate 2
```

Create a login with `python -m nexusflow.api.security create-user admin --role admin`, then open
http://127.0.0.1:18000 for the dashboard (API docs at `/docs`, Prefect UI at
http://127.0.0.1:14200). `python -m nexusflow.stack status` shows every service with its memory;
`python scripts/e2e.py` runs the whole workflow and checks it.

## Tests

```bash
python scripts/ci.py                                      # the CI jobs locally (lint, mypy, tests, audits, builds)
.venv/Scripts/python -m pytest tests/unit                 # 89 tests, no services needed
.venv/Scripts/python -m pytest tests/integration          # 34 tests; needs core (+ streaming, app for some)
.venv/Scripts/python -m pytest tests/distributed          # 5 kill tests; needs `stack up distributed` (or Compose)
python scripts/ci.py ui                                   # every dashboard page in headless Chrome (strict)
python scripts/ci.py terraform                            # terraform fmt + checkov (validate/tflint run in CI)
.venv/Scripts/python -m nexusflow.warehouse.dbt build     # dbt models and 59 data tests
.venv/Scripts/python scripts/reliability.py               # failure scenarios
```

## Repository layout

```
nexusflow/          shared Python package
  events/           event contract, validation, generator, publisher
  kafka/            producer, validating consumer, DLQ, replay, topics
  warehouse/        lakehouse → PostgreSQL load, dbt runner
  features/         Feast definitions and store
  ml/               training, evaluation, promotion gates, rollback (lifecycle), dataset versions
  monitoring/       drift and performance monitoring, registry access
  api/              FastAPI app, live feed, scoring
  stack.py          native service manager (replaces docker compose), incl. the distributed profile
  lineage.py        generated data lineage (docs/lineage.md)
streaming/          Spark Structured Streaming and Gold batch jobs
warehouse/dbt/      dbt project
orchestration/      Prefect flows and schedules
frontend/           React dashboard
configs/ml/         training configs (seed, split, candidates, promotion gates)
contracts/events/   versioned JSON Schema event contracts
infra/hadoop-windows/  Hadoop file-system shim so Spark runs on Windows without winutils.exe
infra/aws/          Terraform: modules, dev and prod environments, deploy/teardown scripts (not deployed)
infra/observability/  Prometheus config, alert rules, Grafana dashboard
deploy/compose/     distributed profile for Linux (3 Kafka brokers, Spark master + 2 workers)
docker/             API image, Spark node image
scripts/            env setup, end-to-end workflow, reliability scenarios
benchmarks/         benchmark suite and measured results
docs/               architecture, ADRs, runbook, per-area documentation
```

## Limitations (honest scope)

- **One machine.** The default stack is one Kafka broker and Spark in local mode. The distributed
  profile (3 brokers, Spark standalone with 2 workers) runs on the same machine. It proves replication
  and failover, not cluster scaling ([distributed.md](docs/distributed.md)).
- **AWS is designed, not deployed.** The Terraform is statically checked in CI. The application would
  still need S3 lake paths and MSK IAM authentication to run there ([aws.md](docs/aws.md#gaps-before-a-real-deployment)).
- **Synthetic data.** Fraud labels come from the generator's own rules, so model scores are far higher
  than real fraud detection achieves; the first fraud model even reached PR-AUC 1.0 until the
  generator was made more realistic ([ml.md](docs/ml.md#a-generator-flaw-found-by-the-first-training-run)).
- **Windows specifics.** Kafka on Windows cannot delete topics or expired segments while running;
  PostgreSQL 13 is used because those binaries were already installed (it is past end of life).
- **Prefect instead of Airflow**, because Airflow does not run natively on Windows ([ADR 0002](docs/adr/0002-prefect-for-orchestration.md)).
- The project started on Docker (Phases 1–3) and moved to native processes at the owner's request
  ([ADR 0001](docs/adr/0001-native-runtime-instead-of-docker.md); history in [design-decisions.md](docs/design-decisions.md)).
- **Benchmarks are single-machine numbers** on a laptop with about 1 GB of free RAM. Repeated runs
  give a median and a range, but other load on the machine moves them ([benchmarks.md](docs/benchmarks.md)).
