# NexusFlow – Real-Time Distributed Data and ML Platform

NexusFlow processes a fictional e-commerce company's activity and transaction events in real time:
Kafka ingestion, Spark Structured Streaming into a Bronze/Silver/Gold lakehouse on MinIO, dbt models
in PostgreSQL, a Feast feature store, scikit-learn models tracked in MLflow, FastAPI inference and
monitoring services, Airflow orchestration and a React dashboard.

> **Status: under construction (Phase 1 complete).** This README is expanded as each phase is
> implemented and verified. See [docs/implementation-plan.md](docs/implementation-plan.md) for the
> plan, the environment findings and the phase exit criteria, and
> [docs/design-decisions.md](docs/design-decisions.md) for decisions made so far.

## What works today

- Core infrastructure under Docker Compose: PostgreSQL 16, MinIO, Kafka 3.9 (KRaft) and an MLflow 3
  tracking server with a PostgreSQL backend and MinIO artifact store, all with health checks and
  memory limits.
- Validated configuration (`nexusflow/config.py`) and an idempotent bootstrap
  (`python -m nexusflow.bootstrap`).

## Quick start (core services)

Requirements: Docker with Compose v2, Python 3.12.

```bash
python scripts/init_env.py                 # creates .env with random local secrets
docker compose up -d --build               # PostgreSQL, MinIO, Kafka, MLflow
python -m venv .venv
.venv/Scripts/pip install -r requirements/platform.lock.txt   # Linux/macOS: .venv/bin/pip
.venv/Scripts/python -m nexusflow.bootstrap
```

| Service | URL |
|---|---|
| MLflow | http://localhost:15000 |
| MinIO console | http://localhost:19001 |
| PostgreSQL | localhost:15432 |
| Kafka (from the host) | localhost:19092 |

If `pip` or `docker compose build` fails with `CERTIFICATE_VERIFY_FAILED`, an antivirus or proxy is
inspecting HTTPS; see [infra/certs/README.md](infra/certs/README.md). On Windows, set
`PYTHONUTF8=1` so MLflow's console output does not fail on the cp1252 code page.

Stop everything with `docker compose down` (data volumes are kept; add `-v` to delete them).
