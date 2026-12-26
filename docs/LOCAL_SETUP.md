# Local setup

NexusFlow runs entirely on your machine: no cloud account, API key, Docker or administrator rights.
Every service is an ordinary process managed by `python -m nexusflow.stack`, bound to 127.0.0.1.

## 1. Prerequisites

| | Version | Windows | Linux (Debian/Ubuntu) | macOS (Homebrew) |
|---|---|---|---|---|
| Python | 3.12 | python.org installer | `sudo apt install python3.12 python3.12-venv` | `brew install python@3.12` |
| Java (JDK) | 17+ (21 tested) | Temurin or Oracle JDK installer | `sudo apt install openjdk-21-jdk-headless` | `brew install openjdk@21` |
| PostgreSQL server binaries | 13+ | EnterpriseDB installer (a running service is not needed) | `sudo apt install postgresql` (16 on Ubuntu 24.04) | `brew install postgresql@16` |
| Node.js | 20+ (24 tested) | nodejs.org installer | nodesource or `nvm` | `brew install node` |
| Hardware | 4 cores, 8 GB RAM, 10 GB disk | | | |

How they are found:
- **Java:** `JAVA_HOME`, then `java` on `PATH`, then the standard JDK folders.
- **PostgreSQL:** `PG_BIN`, then the standard install folders, then `PATH`. NexusFlow only runs
  `initdb` and `pg_ctl`, and starts its own cluster on port 15432. A PostgreSQL service you already
  run is left alone.
- **Node.js:** needed only to build the dashboard. Without it, the API runs without a UI.

Tested platforms:
- **Windows 10**, natively: day-to-day development. On 2026-12-26, a fresh clone ran
  `python scripts/quickstart.py --verify` to completion: Kafka downloaded and verified, 204,837 events
  streamed, 80/80 dbt nodes, both models trained (purchase PR-AUC 0.953, fraud 0.903) and the
  11-step end-to-end check passed (`pip install` was not repeated in that test).
- **Ubuntu (GitHub Actions)**: the CI quickstart job runs every step below from a fresh clone.
- **macOS:** the code paths exist (Homebrew paths, `java_home`), but it has not been run on a Mac.

## 2. Install

```bash
git clone https://github.com/MAHAASWINJ/NexusFlow.git
cd NexusFlow
python3.12 -m venv .venv
# Windows: .venv\Scripts\activate      Linux/macOS: source .venv/bin/activate
pip install -r requirements/platform.lock.txt
```

The lock file pins every package to an exact version. Installing takes a few minutes and about 1.6 GB,
mostly PySpark, Prefect, MLflow and Feast.

## 3. One command: quickstart

```bash
python scripts/quickstart.py            # 14 days of history; --days 12 is the minimum
```

It runs these steps, each idempotent, so a rerun continues where a failure stopped:

| Step | Command it runs |
|---|---|
| Configuration with random local secrets | `python scripts/init_env.py` → `.env` (git-ignored) |
| Download Kafka 3.9.1 and the Spark connector jars, checksum-verified | `python -m nexusflow.stack fetch` |
| PostgreSQL cluster, Kafka storage | `python -m nexusflow.stack init` |
| Start PostgreSQL, Kafka, Spark streaming | `python -m nexusflow.stack up core streaming` |
| Databases, schemas, topics | `python -m nexusflow.bootstrap` |
| Simulated history (reproducible: seed 7) | `python -m nexusflow.events.publish --mode backfill --days 14 --rate 0.3 --seed 7` |
| Wait until Spark has processed every record | (built in) |
| Warehouse load, quality gate, dbt models and tests | `python -m orchestration.flows warehouse_pipeline` |
| Feature store | `python -m nexusflow.features.store apply`, then `materialize` |
| Train, evaluate, register both models | `python -m nexusflow.ml.train_purchase`, `python -m nexusflow.ml.train_fraud` |
| Build the dashboard | `npm ci && npm run build` in `frontend/` |
| Start the API and dashboard; create user `admin` | `python -m nexusflow.stack up app` |

Then open **http://127.0.0.1:18000** and sign in as `admin`. The password is in
`data/quickstart-admin.txt`, which is local and git-ignored. Add `--verify` to finish with the 11-step
end-to-end check (`scripts/e2e.py`).

## 4. Day to day

```bash
python -m nexusflow.stack status                          # every service: state, port, memory
python -m nexusflow.stack up all                          # core, streaming, orchestration (Prefect), app
python -m nexusflow.stack up observability                # Prometheus :19090 + Grafana :13000 (needs: stack fetch --observability)
python -m nexusflow.events.publish --mode realtime --rate 2   # live events; watch the Live stream page
python -m nexusflow.stack logs spark-streaming -n 100
python -m nexusflow.stack down                            # stop everything
python -m nexusflow.api.security create-user alice --role analyst   # more dashboard users
```

| Service | Address |
|---|---|
| Dashboard and API (OpenAPI docs at `/docs`) | http://127.0.0.1:18000 |
| Dashboard dev server with hot reload (`cd frontend && npm run dev`) | http://127.0.0.1:15173 |
| Prefect UI | http://127.0.0.1:14200 |
| Spark UI | http://127.0.0.1:14040 |
| PostgreSQL | 127.0.0.1:15432 (user and password in `.env`) |
| Kafka | 127.0.0.1:19092 |

All state lives in `data/`. To start over: `python -m nexusflow.stack down`, delete `data/`, and run
the quickstart again. Ports can be changed in `.env`.

## 5. Tests

```bash
python scripts/ci.py                         # what CI runs: lint, types, unit tests, audits, builds, contracts, dbt
pytest tests/unit                            # no services needed
pytest tests/integration                     # with the stack running
python scripts/e2e.py                        # 11 steps against the running platform, with timings
python scripts/ci.py ui                      # every dashboard page in headless Chrome or Edge
```

## 6. Optional profiles

- **Distributed profile:** 3 Kafka brokers and a Spark master with 2 workers, on this machine.
  `python -m nexusflow.stack up distributed` ([distributed.md](distributed.md)).
- **AWS integrations:** Amazon S3 and MSK with IAM, using your existing resources
  ([AWS_SETUP.md](AWS_SETUP.md)). Off unless configured.

Problems: [TROUBLESHOOTING.md](TROUBLESHOOTING.md).
