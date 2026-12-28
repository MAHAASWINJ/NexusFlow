# Local setup

NexusFlow runs on your machine: no cloud account, API key, Docker or administrator rights. The default live source
needs internet access.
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
- **Windows 10**, natively: day-to-day development and every check in [STATUS.md](STATUS.md).
- **Ubuntu (GitHub Actions)**: the CI quickstart job runs the quickstart with generated data from a fresh clone. See [STATUS.md](STATUS.md).
- **macOS:** the code paths exist (Homebrew paths, `java_home`), and CI runs the unit tests, Kafka, PostgreSQL and Spark on macOS.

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
python scripts/quickstart.py                 # live public edits, plus replayed real transactions
python scripts/quickstart.py --no-replay     # the live stream only
python scripts/quickstart.py --synthetic     # generated data, for development and tests
```

| Step | Command it runs |
|---|---|
| Configuration with random local secrets | `python scripts/init_env.py` → `.env` (git-ignored) |
| Download Kafka and the Spark connector jars, checksum-verified | `python -m nexusflow.stack fetch` |
| PostgreSQL cluster, Kafka storage | `python -m nexusflow.stack init` |
| Start PostgreSQL, Kafka, Spark streaming | `python -m nexusflow.stack up core streaming` |
| Check and start the live source | `python -m nexusflow.connectors.run check`, then `stack up sources` |
| Replay the public transaction datasets (BATCH) | `python -m nexusflow.events.publish --source replay --mode backfill` |
| Load, quality gate, dbt, features | `python -m orchestration.flows warehouse_pipeline`, `python -m nexusflow.features.store ...` |
| Train the card-fraud and purchase models | `python -m nexusflow.ml.train_cards`, `train_purchase` |
| Download edit history in the background | `python -m nexusflow.connectors.run history --days 4` |
| Dashboard, API, user `admin` | `python -m nexusflow.stack up app` |

Open **http://127.0.0.1:18000** and sign in as `admin`. The password is in `data/quickstart-admin.txt`, which is
local and git-ignored.

**If the live source cannot be reached, the script stops with the reason.** It never continues with generated data.

**The edit model comes later.** Wikimedia's rate limit stretches four days of history over several hours. When
`data/run/history.log` says it is finished:

```bash
python -m orchestration.flows warehouse_pipeline
python -m nexusflow.features.store materialize
python -m nexusflow.ml.train_edits
```

Live edits are scored from then on, if the model passes its gates.

## 4. Day to day

```bash
python -m nexusflow.stack status                          # every service: state, port, memory
python -m nexusflow.stack up all                          # core, streaming, sources, orchestration (Prefect), app
python -m nexusflow.stack up observability                # Prometheus :19090 + Grafana :13000 (needs: stack fetch --observability)
python -m nexusflow.stack up sources                      # the live source; `down ingest` disconnects it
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
| Webhook receiver, the only port to expose through a tunnel | 127.0.0.1:18010 |

All state lives in `data/`. To start over: `python -m nexusflow.stack down`, delete `data/`, and run
the quickstart again. Ports can be changed in `.env`.

## 5. Tests

```bash
python scripts/ci.py                         # what CI runs: lint, types, unit tests, audits, builds, contracts, dbt
pytest tests/unit                            # no services needed
pytest tests/integration                     # with the stack running
python scripts/verify_live.py                # 12 checks with real live edits
python scripts/e2e.py                        # 11 steps with generated data (DATA_MODE=synthetic only)
python scripts/ci.py ui                      # every dashboard page in headless Chrome or Edge
```

## 6. Optional profiles

- **Distributed profile:** 3 Kafka brokers and a Spark master with 2 workers, on this machine.
  `python -m nexusflow.stack up distributed` ([distributed.md](distributed.md)).
- **Your Shopify store:** [shopify.md](shopify.md). WooCommerce, Stripe, generic webhooks and files:
  [DATA_PIPELINES.md](DATA_PIPELINES.md).
- **Object store** for copies of the lake and the models, or for the lake itself: [OBJECT_STORAGE.md](OBJECT_STORAGE.md).
- **Searchable logs** in Grafana: `stack fetch --observability`, then `stack up observability logs`.
- **Credentials in OpenBao** instead of `.env`: [SECRETS.md](SECRETS.md).

| Optional service | Start | Address | Memory, measured |
|---|---|---|---|
| SeaweedFS | `stack up storage` | 127.0.0.1:18333 | 25 to 100 MB; up to 550 MB while copying |
| Loki and the log worker | `stack up logs` | 127.0.0.1:13100, 18020 | 65 to 110 MB, worker 25 to 100 MB |
| OpenBao | `stack up secrets` | 127.0.0.1:18200 | about 65 MB |

`python -m nexusflow.stack down` also stops these. Each keeps its data in its own folder below `data/`.

Problems: [TROUBLESHOOTING.md](TROUBLESHOOTING.md).
