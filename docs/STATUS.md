# Status: what works, what was checked, what is open

State on 28 December 2026. Every "verified" names the check. Machine: Ryzen 5 PRO 2500U (4 cores), 7 GB
RAM, Windows 10, everything native.

- **Verified:** implemented, and the named check passed.
- **Not verified:** implemented, but never run against the real thing.
- **Partial:** part of it is missing.
- **Simulated:** works only with generated data or a stand-in.
- **Not implemented.**

## Sources

| Feature | Status | Evidence or gap |
|---|---|---|
| Live public edits (Wikimedia EventStreams) | Verified | `scripts/verify_live.py` |
| Edit history with outcomes (Wikimedia API) | Verified | 410,319 article edits over four days, with rate limits and resumes |
| Replayed retail and card datasets | Verified | real data, checksums; labelled BATCH |
| CSV and JSON import | Verified | unit tests |
| Shopify: authentication, backfill, webhooks, replay, reconciliation | **Not verified with a real store** | 19 of 19 checks with a stand-in store and a real HTTPS tunnel; queries valid against Shopify's schema. [Details](shopify.md) |
| WooCommerce: webhooks, sync, local shop | Verified with a **local** shop | `scripts/verify_woocommerce.py`, 16 of 16, real WooCommerce 11.4.1. Its orders are test orders. Not verified: a hosted shop, https, card payments. [Details](woocommerce.md) |
| Stripe webhooks | **Not verified with the real service** | signature and mapping tests with local requests |
| Shopify: features for ML (dbt, Feast) | **Partial** | tested on invented orders (4 tests). Table is empty without a store, and no model uses it |
| Generic signed webhook | Verified | unit tests |
| Generator | Simulated | tests and CI only, labelled SYNTHETIC |
| No silent fallback to generated data | Verified | live check 10; `DATA_MODE` is only ever set by the operator |

## Pipeline

| Feature | Status | Evidence or gap |
|---|---|---|
| Kafka → Spark → Bronze, Silver, Gold | Verified | live checks 3 to 5 |
| Resume after a lost connection | Verified | live checks 10 and 11; real gaps of 48 and 76 minutes closed without a missing minute |
| Spark restart without loss or repeats | Verified | live check 12 on real edits; killed mid-batch on generated data, nothing lost or repeated, recovered within two minutes |
| Reconciliation between Kafka and Silver, with repair | Verified | found and recovered 8,152 records lost to a watermark fault, which is fixed |
| Quarantine, dead-letter topic, replay | Verified | integration tests |
| dbt models and tests | Verified | 127 of 127 on live data |
| Outages of Kafka, PostgreSQL and the model store | Verified | `scripts/reliability.py` on a separate installation with generated data. [Times](reliability.md) |
| Lake in object storage (SeaweedFS) | Verified | 14 of 14 checks with the real Spark jobs, restart included (`scripts/verify_s3_lake.py`). Not used by the running installation, whose lake is a folder |
| Copies of the lake and the models in SeaweedFS | Verified | upload, download, outage, hard stop, wrong key; 40 model files (92 MB) of the running installation copied |
| Other S3-compatible servers (MinIO, Garage, ...) | **Not verified** | should work by address and key |
| Several Kafka brokers and Spark workers | Verified on **one machine only** | version 2 tests; not repeated for version 3. Says nothing about scaling across machines |

## Machine learning

| Feature | Status | Evidence or gap |
|---|---|---|
| Edit revert risk | Verified, in service | test PR-AUC 0.283, best baseline 0.172. Weak for registered authors |
| Card fraud | Verified, in service on request | test PR-AUC 0.802, best baseline 0.700. One 2013 dataset only |
| Purchase propensity | Trained, **not in service** | 0.339 against a baseline of 0.346, so its gate refused it |
| Fraud detector | Simulated | generated data only |
| Live scoring of real edits | Verified | live check 8 |
| Same features in training and serving | Verified | `tests/integration/test_mlops.py` |
| Outcome feedback | Verified | revert tags arrive by themselves; `POST /api/v1/outcomes` tested |
| **Quality of live predictions** | **Not known yet** | needs edits at least 72 hours old, so from 30 December 2026 |
| Drift monitoring | Verified on live predictions | raised an alert on 27 December. Cause: the 24-hour activity counters were still filling. The largest feature shift (PSI) fell from 5.2 to 0.23 within 45 minutes |
| MLflow registry, gates, rollback | Verified | unit tests; rollback and return through the API in `tests/integration/test_mlops.py` |

## Serving, dashboard, security

| Feature | Status | Evidence or gap |
|---|---|---|
| Dashboard on live data; LIVE, BATCH, SYNTHETIC, DISCONNECTED | Verified | 21 of 21 browser checks on live data and 24 of 24 on generated data |
| Revocable sessions, one-time WebSocket tickets | Verified | integration tests |
| Shared rate limits | Verified in one process group | not run on several machines |
| Separate database logins | Verified | integration tests; used by the running API |
| TLS between services | Not implemented | everything listens on 127.0.0.1 |
| Prometheus, Grafana | Verified | targets up, both data sources healthy, 35 panels |
| 18 alert rules | Verified with `promtool`; 5 of them on induced failures (version 2) | the 4 new ones only with `promtool` |
| Logs in Loki | Verified | rotation, outage and masking of credentials (`scripts/verify_infrastructure.py`) |
| Credentials from OpenBao | Verified | same script. Not used by the running installation |
| Structured (JSON) logs | Verified | `LOG_FORMAT=json`; unit test |
| Log rotation and retention | Verified | unit test with a process that keeps writing. PostgreSQL's log only while it is stopped |

## Platforms

| Feature | Status | Evidence or gap |
|---|---|---|
| Windows 10 | Verified | everything on this page |
| Ubuntu | Verified except for two checks | CI for `5380379`: unit and integration tests, quickstart, end-to-end check and the cluster with killed brokers passed. The browser check and the log-shipping check failed on faults in the workflow, the check itself and buffered log writing; fixed, not run there yet |
| macOS | Verified for `4078dc2`: unit tests, PostgreSQL, Kafka, Spark | not run for `5380379`: GitHub had no free machine |
| Docker images for the API and the Spark job | Built and smoke-tested in CI | for `5380379`; Docker cannot run on the development machine |
| AWS | Removed | [AWS_REPLACEMENT.md](AWS_REPLACEMENT.md) |
| RabbitMQ, NATS, Keycloak | Not implemented | no component needs them |

## To do

1. Connect a real Shopify store: `SHOPIFY_STORE_DOMAIN`, `SHOPIFY_CLIENT_ID`, `SHOPIFY_CLIENT_SECRET`, then the steps in
   [shopify.md](shopify.md).
2. Set `WIKIMEDIA_CONTACT`, as Wikimedia asks of automated clients.
3. Push the CI fixes, and look at the Ubuntu and macOS jobs.
4. From 30 December, read the live quality of the edit model on the Edit risk page.
