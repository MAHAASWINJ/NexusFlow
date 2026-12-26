# NexusFlow: real-time data and ML platform you can run on a laptop

[![CI](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

NexusFlow takes a simulated e-commerce event stream and turns it into analytics, fraud and
purchase-propensity predictions, and monitoring, end to end. Every stage is a real component, not a
diagram:

- **Ingest and stream:** Kafka ingestion with validation and a dead-letter queue, then Spark Structured
  Streaming into a Bronze/Silver/Gold Parquet lakehouse.
- **Warehouse and features:** PostgreSQL with dbt models and tests, and a Feast feature store.
- **ML:** scikit-learn models tracked and gated in MLflow.
- **Serve:** a FastAPI service and a React dashboard.
- **Run:** Prefect orchestration, with Prometheus and Grafana for observability.

**It runs locally with one command: no cloud account, no API keys, no Docker.** If you have
them, the optional AWS integrations (Amazon S3 and MSK with IAM) connect to your existing resources.

![Overview](docs/screenshots/overview.png)

## Why

Data platforms are usually demonstrated with slides, or with cloud stacks that cost money to try.
NexusFlow is a complete, inspectable platform for learning and experimentation. It works with messy
data (duplicates, late and out-of-order events, schema changes, invalid records), with exactly-once
outputs, point-in-time-correct features, gated model promotion and failure recovery. Each of these is
tested rather than claimed.

## Capabilities

| Area | What you get | Details |
|---|---|---|
| Events | Session-based generator with fraud ground truth and injected faults; versioned JSON Schema contracts with a compatibility gate in CI | [DATA_PIPELINES.md](docs/DATA_PIPELINES.md) |
| Streaming | Kafka with an idempotent producer and a DLQ; Spark Bronze, Silver, Quarantine and Gold with checkpoints, de-duplication and a watermark. A hard-kill test shows no record lost or duplicated | [data-engineering.md](docs/data-engineering.md) |
| Warehouse | Idempotent incremental load, data-quality gate, 21 dbt models and 59 tests (one checks for leakage), generated lineage | [warehouse-and-orchestration.md](docs/warehouse-and-orchestration.md), [lineage.md](docs/lineage.md) |
| ML | Feast offline and online store; purchase-propensity and fraud models, each selected from 3 candidates; dataset versions, calibration, promotion gates, rollback; a test that training and serving see the same features | [ML_PIPELINE.md](docs/ML_PIPELINE.md) |
| Serving and UI | FastAPI with JWT roles, real-time scoring of every payment, drift and performance monitoring; an 18-page React dashboard with drill-downs | [api.md](docs/api.md) |
| Operations | Prefect schedules and retries; Prometheus metrics with 14 tested alert rules and a Grafana dashboard; a failure/recovery timeline | [observability.md](docs/observability.md) |
| Distributed profile | 3 Kafka brokers (RF 3) and Spark with 2 workers, run locally or with Docker Compose, with broker-kill and worker-kill tests | [distributed.md](docs/distributed.md) |
| AWS (optional) | S3 lake sync, MSK IAM authentication for every Kafka client, a read-only access check; Terraform for a full deployment (validated, never applied) | [AWS_SETUP.md](docs/AWS_SETUP.md) |

## Architecture

```mermaid
flowchart LR
  GEN[Event generator<br/>faults + fraud ground truth] -->|idempotent producer| K[(Kafka<br/>local or Amazon MSK)]
  K --> SS[Spark Structured Streaming<br/>6 queries, checkpoints]
  SS --> B[(Bronze)] & S[(Silver<br/>validated, de-duplicated)] & Q[(Quarantine + DLQ)]
  S --> G[(Gold windows)]
  B & S & G -. optional s3-sync .-> S3[(Amazon S3)]
  S & Q -->|incremental, idempotent| PG[(PostgreSQL)]
  PG --> DBT[dbt: staging → marts → features]
  DBT --> F[Feast]
  F --> ML[Training + MLflow registry]
  ML --> API[FastAPI]
  F --> API
  K -->|live scoring| API
  API --> UI[React dashboard]
  P[Prefect] -.-> PG & DBT & F & ML
```

Seven more views: the event sequence, deployments, the data model, the ML lifecycle, security, and
failure and recovery ([docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)). Design decisions are recorded in
[docs/adr](docs/adr/README.md).

**Stack:**
- **Data:** Python 3.12, Apache Kafka 3.9 (KRaft), PySpark 4.2, PostgreSQL, dbt, Feast.
- **ML:** scikit-learn, MLflow.
- **App:** FastAPI, React 18 with TypeScript, Vite and Recharts.
- **Operations:** Prefect 3, Prometheus, Grafana.
- **AWS:** boto3/botocore and Terraform, optional.

## Quick start (local, about 20 minutes)

You need Python 3.12, Java 17+, PostgreSQL server binaries and Node 20+. Per-OS install commands are in
[docs/LOCAL_SETUP.md](docs/LOCAL_SETUP.md).

```bash
git clone https://github.com/MAHAASWINJ/NexusFlow.git && cd NexusFlow
python3.12 -m venv .venv
source .venv/bin/activate              # Windows: .venv\Scripts\activate
pip install -r requirements/platform.lock.txt
python scripts/quickstart.py          # fetch Kafka, init, start, backfill, transform, train, start the app
```

Open **http://127.0.0.1:18000** and sign in as `admin`; the password is in `data/quickstart-admin.txt`.
Then send live traffic and watch it flow through the dashboard:

```bash
python -m nexusflow.events.publish --mode realtime --rate 2
```

## Configuration

Everything is configured with environment variables. `python scripts/init_env.py` writes `.env` from
[.env.example](.env.example) and replaces every placeholder with a random secret; `.env` is never
committed. Settings are validated at startup, and a missing or placeholder secret stops the process
with a message that says what to run.

## Running components

| Component | Command |
|---|---|
| All services | `python -m nexusflow.stack up all`, then `status`, `logs <service>`, `down` |
| Publish events | `python -m nexusflow.events.publish --mode backfill\|realtime\|burst` |
| Warehouse pipeline (load, quality gate, dbt, Gold) | `python -m orchestration.flows warehouse_pipeline` |
| Feature store | `python -m nexusflow.features.store apply` / `materialize` |
| Train models (gated promotion) | `python -m nexusflow.ml.train_purchase`, `python -m nexusflow.ml.train_fraud` |
| Roll back a model | `python -m nexusflow.ml.lifecycle rollback fraud-detector` |
| Score through the API | `POST /api/v1/predict/fraud`, `GET /api/v1/predict/purchase/{customer_id}` (OpenAPI at `/docs`) |
| Observability | `python -m nexusflow.stack fetch --observability`, then `up observability` (Grafana :13000) |

## Testing

```bash
python scripts/ci.py              # what CI runs: lint, mypy, unit tests, audits, dashboard build, contracts, dbt, alert rules
pytest tests/unit                 # 100 tests, no services needed
pytest tests/integration          # 34 tests against the running stack
pytest tests/distributed          # 5 kill tests (python -m nexusflow.stack up distributed)
python scripts/e2e.py             # 11-step end-to-end workflow with timings
python scripts/ci.py ui           # every dashboard page in headless Chrome
```

On every push, GitHub Actions runs these checks plus:
- integration tests against PostgreSQL and Kafka containers;
- the Compose distributed profile;
- Terraform validate, tflint and checkov;
- a fresh-clone quickstart on Ubuntu.

## Example workflows

- **Follow an event from generation to a prediction:** [DATA_PIPELINES.md](docs/DATA_PIPELINES.md#example-follow-one-day-of-data).
- **Train, compare and roll back a model:** [ML_PIPELINE.md](docs/ML_PIPELINE.md#rollback-and-champion-history),
  and the model comparison on the dashboard's *Model registry* page.
- **Kill a Kafka broker and watch no data being lost:** [distributed.md](docs/distributed.md#failure-tests).
- **Copy the Gold layer to S3 (dry run first):** [AWS_SETUP.md](docs/AWS_SETUP.md#2-s3-sync-the-lake-with-an-existing-bucket).

## Results

All measured on a 4-core, 7 GB laptop. Methods and raw results are in [docs/benchmarks.md](docs/benchmarks.md).

| | Result |
|---|---|
| Fraud model (time-based holdout, 2.8 % fraud) | PR-AUC 0.902, precision 0.77, recall 0.84 (isolation-forest baseline: 0.356) |
| Purchase-propensity model | ROC-AUC 0.833, PR-AUC 0.958 at an 82 % base rate |
| End-to-end latency, producer → committed Silver (p50) | 36.8 s |
| Ingestion throughput | 10,490 records/s, 0 undelivered over 10.8 million records |
| Spark crash mid-batch | no record lost or duplicated; recovered in 143 s |
| Kafka leader killed (3 brokers) | new leader in 7.6 s; 0 of 30,000 records lost or duplicated |

The models are trained on synthetic data, so their scores are far higher than real fraud detection
achieves.

## Known limitations

- **One machine.** The distributed profile proves replication and failover on one machine, not
  scaling. On a laptop it is slower than local mode.
- **Synthetic data.** The generator's rules define fraud, which a model can partly learn back.
- **AWS is partial by design.** S3 sync and MSK IAM are implemented and unit-tested, but have not been
  run against a real bucket or cluster. The Terraform has never been applied, and the streaming job
  writes to a local lake rather than directly to S3 ([AWS_SETUP.md](docs/AWS_SETUP.md)).
- **Platforms.** Developed on Windows 10, and the quickstart is tested on Ubuntu in CI. macOS paths
  are supported but have not been tested on a Mac.
- **Windows Kafka.** Kafka on Windows cannot delete topics while it runs ([TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md)).

## Roadmap

- Spark writing directly to S3 (`s3a://`), with checkpoints on EFS.
- Container images for the streaming and flows services, and a one-off bootstrap task for ECS.
- macOS verification, and a CI job on macOS.
- Probability recalibration (Platt or isotonic) for the models.
- A schema registry service for multi-team event producers.

## Contributing, security, license

- **Contributions** are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the
  [Code of Conduct](CODE_OF_CONDUCT.md).
- **Security issues:** report them privately as described in [SECURITY.md](SECURITY.md).
- **License:** [Apache License 2.0](LICENSE).

Project history: [docs/upgrade-report.md](docs/upgrade-report.md). Troubleshooting:
[docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).
