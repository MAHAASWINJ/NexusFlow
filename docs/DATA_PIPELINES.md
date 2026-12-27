# Data pipelines

How data gets into NexusFlow, what happens to it, and how each step is run and checked. Depth on Kafka, Spark
and the lake: [data-engineering.md](data-engineering.md). Load, dbt and orchestration:
[warehouse-and-orchestration.md](warehouse-and-orchestration.md). Table-level lineage: [lineage.md](lineage.md).

```mermaid
flowchart LR
  W[Wikimedia EventStreams<br/>LIVE] --> C
  H[Edit history, public datasets,<br/>CSV / JSON files<br/>BATCH] --> C
  R[Shopify, WooCommerce, Stripe,<br/>generic webhooks<br/>optional, signed] --> C
  G[Generator<br/>SYNTHETIC, tests only] -.-> C
  C[connectors<br/>cursor, retry, provenance] --> K[(Kafka)]
  K --> S[Spark: validate, de-duplicate]
  S --> L[(Bronze · Silver · Gold<br/>data/lake or S3)]
  S -. invalid .-> Q[(quarantine + DLQ)]
  L & Q -->|incremental load| P[(PostgreSQL)]
  P -->|quality gate| D[dbt] --> F[Feast] --> M[models]
  K -->|live consumer| A[API: scoring, dashboard]
  M --> A
```

## Modes

`DATA_MODE` in `.env` decides what the platform ingests. It is never changed for you.

| Mode | Source | Shown as |
|---|---|---|
| `live` (default) | public Wikipedia edits as they happen | LIVE, or DISCONNECTED with the error and the last successful time |
| `batch` | replayed public datasets, downloaded edit history, imported files | BATCH |
| `synthetic` | the event generator | SYNTHETIC |

Every event carries its `source` and `data_mode` from the connector to the dashboard, so batch records are never
counted as live, whatever the current mode. If the live source is unreachable, the platform says so and keeps
trying. It does not switch to another source.

## Sources

| Source | Kind | Account needed | Verified |
|---|---|---|---|
| Wikimedia EventStreams | live stream, resumes from its cursor | none | with the real service |
| Wikimedia Action API (edit history) | paginated, rate-limited batch | none | with the real service |
| Online Retail II (UCI), Credit Card Fraud (ULB, OpenML) | public datasets, replayed | none | with the real data |
| Shopify | GraphQL Admin API and webhooks | your store | against a stand-in; **not with a real store** ([shopify.md](shopify.md)) |
| WooCommerce, Stripe | signed webhooks | yours | with locally signed requests; **not with the real services** |
| Generic webhook | signed JSON | a shared secret | with locally signed requests |
| CSV, JSON, JSON lines | file import | none | automated tests |

### Wikimedia (default)

```bash
python -m nexusflow.connectors.run check                # connects, reads one event, prints its age
python -m nexusflow.stack up sources                    # the live connector as a supervised service
python -m nexusflow.connectors.run history --days 4     # past edits with outcomes, for training (hours)
python -m nexusflow.connectors.run history --resume     # after an interruption
```

One server-sent-events connection carries edits (`recentchange`) and the tag `mw-reverted`, which appears once
somebody undoes an edit. The first become `page_edited` events, the second confirmed outcomes. After a disconnect
the connector sends the last position that Kafka acknowledged, so edits made in between are delivered too.

Set `WIKIMEDIA_CONTACT` to an e-mail address or URL of yours: Wikimedia asks automated clients for one. It is
sent to Wikimedia only. Editor names are stored as a salted hash, comments only as a length.

**These are edits, not purchases.** They carry no money, so they never appear in revenue, and a reverted edit is
not fraud.

### Public transaction datasets

```bash
python -m nexusflow.events.sources fetch                              # about 90 MB, checksums verified
python -m nexusflow.events.publish --source replay --mode backfill
```

| Dataset | Content | Licence |
|---|---|---|
| [Online Retail II](https://doi.org/10.24432/C5CG6D) | every invoice line of a UK online shop, December 2009 to December 2011 | CC BY 4.0 |
| [Credit Card Fraud](https://www.openml.org/d/1597) (Worldline and ULB) | two days of European card payments with confirmed fraud labels; 28 anonymised components | see the source |

Both are shifted in time by a fixed amount, stored in `data/sources/replay.json`; the original time stays on each
order. An invoice counts as paid when issued, because the shop's data has no payments. Fraud labels follow a fixed
delay, because the data does not say when a fraud was confirmed. Nothing else is filled in: a field the source
lacks stays empty.

### Webhooks

A provider is switched off until its secret is set: `WOOCOMMERCE_WEBHOOK_SECRET`, `STRIPE_WEBHOOK_SECRET`,
`GENERIC_WEBHOOK_SECRET`. Point the provider at `https://<your tunnel>/api/v1/ingest/<provider>`, where the tunnel
forwards to the receiver on port 18010 (`python -m nexusflow.stack up webhook-receiver`). Never expose port 18000.

A generic sender signs `<timestamp>.<body>` with HMAC-SHA256 and sends `X-NexusFlow-Timestamp` and
`X-NexusFlow-Signature` (hex). A request older than five minutes is refused.

### Files

```bash
python -m nexusflow.connectors.run import orders.csv --map total=amount --map id=order_id \
    --set event_type=payment_completed --set currency=EUR
```

Columns named like event fields map by themselves, unknown ones go to `attributes`. Importing the same file twice
changes nothing.

### Generator

`python scripts/quickstart.py --synthetic`, or `DATA_MODE=synthetic`. It exists for tests, CI and load tests.

## Stages

| Stage | What it does | Run it | Guarantee |
|---|---|---|---|
| Ingest | connector to Kafka: `ecommerce.activity`, `ecommerce.transactions`, `wiki.edits`, `shopify.raw`, `ecommerce.labels` | `stack up sources` | at least once; the cursor is stored only after Kafka acknowledged |
| Stream | Bronze (as received), Silver (valid, one row per event), Quarantine (every reason), Gold windows | `stack up streaming` | committed output exactly once |
| Load | new lake files into PostgreSQL | `python -m orchestration.flows warehouse_pipeline` | idempotent |
| Quality gate | freshness, invalid rate, required fields, payment integrity, lateness, volume | same flow | a failure stops the flow before dbt |
| Transform | dbt models and tests | same flow | |
| Features | Feast offline and online store | `python -m nexusflow.features.store materialize` | point in time |
| Reconcile | every Bronze record must be in Silver or in quarantine | `python -m nexusflow.kafka.reconcile [--repair]` | exit code 1 if one is missing |

`stack` stands for `python -m nexusflow.stack`. With orchestration up, Prefect runs the flow hourly.

## Rejected, duplicate and late records

- **Rejected** records go to quarantine and to the `ecommerce.dlq` topic with every reason and their Kafka
  position. The dashboard's Quarantine page lists them. `nexusflow.kafka.replay.replay_dlq` repairs and resends.
- **Duplicates** have the same event id, because ids are derived from the source's own. Silver drops repeats within
  15 minutes, the warehouse any later one.
- **Late** events are kept in Silver and flagged. Only a Gold streaming window that has already closed misses them;
  the daily Gold tables and dbt do not. History (`batch`) stays out of the streaming windows.
- **Backfills** can be published at any time, in any order.

The dashboard's front page shows received, processed, rejected and duplicate counts, consumer lag and freshness.

## Checks

```bash
python scripts/verify_live.py       # 12 checks with real edits, including a disconnect and a Spark restart
python scripts/verify_shopify.py --data-dir <empty directory>                      # with a stand-in store
python scripts/verify_s3_lake.py --moto <moto_server> --work <empty directory>     # a lake on S3, locally
python scripts/e2e.py               # 11 steps with generated data; refuses unless DATA_MODE=synthetic
```

Results: [STATUS.md](STATUS.md).
