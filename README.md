# NexusFlow: a real-time data and ML platform on real data, on one machine

[![CI](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/ci.yml)
[![macOS](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/macos.yml/badge.svg)](https://github.com/MAHAASWINJ/NexusFlow/actions/workflows/macos.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

NexusFlow ingests a public live source, by default every edit on six Wikipedias as it happens, and takes it through
validation, a lakehouse, a warehouse, a feature store and a model to a prediction on a dashboard. An online shop can
be connected as a second live source: WooCommerce, which is free and can run on the same machine, or Shopify. Real
payment data for the fraud model comes from public datasets.

**It runs locally: no cloud account, no API key, no Docker, nothing to pay.**

![Live operations](docs/screenshots/live.png)

*Live operations: edits from six Wikipedias, received, validated and scored as they happen.*

**Contents:** [What is real](#what-is-real-and-what-is-not) · [Quick start](#quick-start) ·
[Connect a shop](#connect-a-shop-optional) · [Architecture](#architecture) · [What it does](#what-it-does) ·
[Results](#results) · [Commands](#commands) · [Project folders](#project-folders) · [Tests](#tests) ·
[Limitations](#limitations)

## What is real, and what is not

| Data | Label on the dashboard | What it is |
|---|---|---|
| Wikipedia edits | **LIVE** | public edits, seconds after they are saved. They are not purchases and carry no revenue |
| Retail invoices, card payments, edit history | **BATCH** | real, historical, public. Replayed, and never shown as live |
| WooCommerce | LIVE once connected | a free, open-source shop, also on this machine ([guide](docs/woocommerce.md)). A local shop's orders are marked as test orders |
| Shopify | LIVE once connected | your own store ([guide](docs/shopify.md)). Tested with a real development store, whose orders are marked as test orders |
| Stripe, other webhooks | LIVE once connected | your own records. Optional; **not yet tested with the real services** |
| Generated events | **SYNTHETIC** | for tests and CI only. Never used unless you ask for it |

If the live source goes away, the dashboard shows **DISCONNECTED**, the error and the last successful time. It does
not fall back to generated data. A prediction is called confirmed only once its outcome is known.

## Quick start

You need Python 3.12, Java 17+, PostgreSQL binaries and Node 20+ ([install commands](docs/LOCAL_SETUP.md)).

```bash
git clone https://github.com/MAHAASWINJ/NexusFlow.git && cd NexusFlow
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements/platform.lock.txt
python scripts/quickstart.py
```

On Windows, in PowerShell:

```powershell
git clone https://github.com/MAHAASWINJ/NexusFlow.git; cd NexusFlow
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements\platform.lock.txt
python scripts\quickstart.py
```

Open **http://127.0.0.1:18000** and sign in as `admin`; the password is in `data/quickstart-admin.txt`. The model
that scores live edits needs a few hours of downloaded history first; the script starts the download and prints what
to run afterwards.

Next time, `python -m nexusflow.stack up all` starts everything and `python -m nexusflow.stack down` stops it.

## Connect a shop (optional)

This installs a real WooCommerce shop on your machine, without an account, a payment or Docker (about 300 MB; on Linux
and macOS install PHP 8 first; tested on Windows only):

```bash
python -m nexusflow.stack fetch --shop          # PHP on Windows, WordPress, WooCommerce; checksums pinned
python -m nexusflow.shop init                   # shop, sample products, API key, webhooks
python -m nexusflow.stack down api flows        # they read the new settings when they start
python -m nexusflow.stack up all webhooks shop
```

Buy something at **http://127.0.0.1:18090**: the webhook is on the *Online shop* page within seconds, and the order
follows with the hourly warehouse run. Nobody can pay in a local shop, so its orders are marked as test orders and
their money is shown as test revenue, apart from real revenue.

To connect a hosted WooCommerce shop or a Shopify store (a free development store is enough), follow
[woocommerce.md](docs/woocommerce.md) or [shopify.md](docs/shopify.md).

![Online shop](docs/screenshots/shop.png)

## Architecture

```mermaid
flowchart LR
  W[Wikimedia<br/>LIVE] --> C[Connectors]
  B[Public datasets, files<br/>BATCH] --> C
  H[WooCommerce, Shopify,<br/>Stripe<br/>signed webhooks, API] --> C
  C --> K[(Kafka)]
  K --> S[Spark Structured<br/>Streaming]
  S --> L[(Lakehouse<br/>Bronze · Silver · Gold<br/>folder or SeaweedFS)]
  S -. invalid .-> Q[(Quarantine, DLQ)]
  L & Q --> P[(PostgreSQL + dbt)]
  P --> F[Feast] --> M[scikit-learn<br/>MLflow]
  K --> A[FastAPI<br/>live scoring]
  F & M --> A --> U[React dashboard]
  O[Prefect] -. schedules .-> P & F & M
  G[Prometheus, Grafana, Loki] -. watch .-> A
```

Seven detailed views are in [ARCHITECTURE.md](docs/ARCHITECTURE.md).

## What it does

| Area | |
|---|---|
| **Ingestion** | Connectors with cursors, retries and rate limits. After a disconnect or restart they continue where Kafka last acknowledged. [DATA_PIPELINES.md](docs/DATA_PIPELINES.md) |
| **Streaming** | Validation, de-duplication and Gold windows. Rejected records are kept with the reason and can be replayed. An hourly reconciliation proves that nothing between Kafka and Silver was lost. [data-engineering.md](docs/data-engineering.md) |
| **ML** | Time-ordered evaluation against simple baselines, calibration, promotion gates, rollback, drift. The same features in training and serving. [ML_PIPELINE.md](docs/ML_PIPELINE.md) |
| **Dashboard** | Source status, throughput, lag, freshness, predictions and their confirmed outcomes, pipeline health |
| **Security** | Roles, sessions that can be revoked, signed webhooks, separate database logins, shared rate limits. [security.md](docs/security.md) |
| **Online shop** | Orders, payments, refunds, products and stock from signed webhooks. An hourly sync fetches what a lost webhook missed. Customers are stored only as a hash. [woocommerce.md](docs/woocommerce.md), [shopify.md](docs/shopify.md) |
| **Optional** | An S3-compatible object store ([OBJECT_STORAGE.md](docs/OBJECT_STORAGE.md)), searchable logs with Loki ([observability.md](docs/observability.md)), credentials in OpenBao ([SECRETS.md](docs/SECRETS.md)), three brokers and a Spark cluster on one machine ([distributed.md](docs/distributed.md)) |

## Results

Measured on a 4-core laptop with 7 GB of RAM. Every feature's state, including what is untested, is in
[STATUS.md](docs/STATUS.md).

| | Result |
|---|---|
| Live check on real edits ([script](scripts/verify_live.py)) | 12 of 12 passed. After a forced disconnect the missed edits were fetched; none lost, none stored twice. The same held for a 76-minute sleep of the laptop |
| WooCommerce, local shop ([script](scripts/verify_woocommerce.py)) | 17 of 17 passed: shop page, checkout, payment, refund, cancellation, stock, and an order whose webhook was lost |
| Shopify, with a stand-in for the store ([script](scripts/verify_shopify.py)) | 19 of 19 passed. Proves NexusFlow's side only |
| Shopify, real development store | 17 of 17 products and 28 stock levels; one order with its payment, stock changes and full refund, from Shopify's webhooks to the dashboard. Median 3.8 s from the change in the store to NexusFlow for the order's 10 webhooks |
| Edit made → in Kafka | median 1.2 s, p95 2.3 s, p99 2.7 s |
| Edit made → prediction | median 2.0 s, p95 3.4 s, p99 5.6 s |
| Edit made → validated in Silver | median 32 s, p95 46 s; Spark runs every 30 s |
| Edit revert risk, on days after the training data | PR-AUC 0.283 (95 % interval 0.269 to 0.296), best baseline 0.172 |
| Card fraud (2013 public dataset) | PR-AUC 0.802 (0.722 to 0.874), best baseline 0.700 |
| Generated load, version 2 | 10 million events into Kafka at 10,490 per second, none undelivered |

Whether the *live* predictions are right is not known yet: an edit's outcome is final after 72 hours.
[Conditions and all numbers](docs/benchmarks.md)

## Commands

| | |
|---|---|
| Services | `python -m nexusflow.stack up all`, `status`, `logs <service>`, `down` |
| Check the live source | `python -m nexusflow.connectors.run check` |
| Check the shop, fetch missed orders | `python -m nexusflow.connectors.woocommerce check`, `sync` |
| Warehouse pipeline | `python -m orchestration.flows warehouse_pipeline` |
| Look for lost records | `python -m nexusflow.kafka.reconcile` |
| Train | `python -m nexusflow.ml.train_edits`, `train_cards`, `train_purchase` |
| Roll back a model | `python -m nexusflow.ml.lifecycle rollback edit-revert-risk` |

Configuration is in `.env`, explained in [.env.example](.env.example).

## Project folders

| Folder | What is in it |
|---|---|
| `nexusflow/` | the platform: connectors, Kafka, API, models, monitoring, and `stack.py`, which starts and stops every service |
| `streaming/` | Spark jobs |
| `orchestration/` | Prefect flows: warehouse, training, monitoring |
| `warehouse/` | dbt models and their tests |
| `frontend/` | React dashboard |
| `contracts/`, `configs/` | event schemas, model settings |
| `infra/` | settings for Prometheus, Grafana, Loki and the local shop; a helper Spark needs on Windows |
| `scripts/`, `benchmarks/`, `tests/` | quickstart and end-to-end checks, measurements, tests |
| `docs/` | guides, decisions, status |

## Tests

```bash
python scripts/ci.py             # lint, types, unit tests, audits, builds, contracts, dbt, alert rules
pytest tests/unit                # no services needed
pytest tests/integration         # against the running stack
python scripts/verify_live.py    # 12 checks on real live edits, including a disconnect and a restart
python scripts/verify_woocommerce.py   # 17 checks: a purchase in the local shop, up to the dashboard's API
```

GitHub runs the lint, type, unit, integration and browser checks on Linux for every push, and part of them on macOS in a workflow of their own, because GitHub sometimes has no
free Mac: [ci.md](docs/ci.md).

## Limitations

- **One machine.** The distributed profile shows failover, not scaling: several brokers and workers share one laptop.
- **A reverted edit is not vandalism or fraud**, only an edit somebody undid.
- **The retail purchase model did not beat its baseline**, so it is not in service.
- **Shopify was tested with one order in a development store**, not with a shop that takes real payments.
- **Not tested with the real service:** Stripe, a WooCommerce shop on a web host.

## More

[Local setup](docs/LOCAL_SETUP.md) · [What replaced AWS](docs/AWS_REPLACEMENT.md) · [Troubleshooting](docs/TROUBLESHOOTING.md) · [API](docs/api.md) ·
[Benchmarks](docs/benchmarks.md) · [Decisions](docs/adr/README.md) · [Contributing](CONTRIBUTING.md) ·
[Security policy](SECURITY.md) · [Apache License 2.0](LICENSE)
