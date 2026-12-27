# API and dashboard (Phases 6–7)

`python -m nexusflow.stack up app` starts the FastAPI service on http://127.0.0.1:18000. It also
serves the built dashboard (`frontend/dist`) from `/`; interactive API docs are at `/docs`.

## Authentication

Every `/api` endpoint requires a bearer token from
`POST /api/v1/auth/login` (`{"username", "password"}` → `access_token`, 30 minutes). `POST /auth/refresh`
renews it, `POST /auth/logout` ends the session. The WebSocket takes a one-time ticket from
`POST /auth/ws-ticket` as `/ws/live?ticket=...`. Required
permission per endpoint: **read** for analytics, monitoring, models, realtime and services;
**predict** for `/predict/*`; **operate** for running data-quality and drift checks and acknowledging
alerts; **admin** for promoting models, user management (`/auth/users`) and the audit log
(`/auth/audit`). `/health` is public. Details: [security.md](security.md).

## Endpoints

| Area | Method and path | Source |
|---|---|---|
| Health | `GET /health` | PostgreSQL, live Kafka feed, champion model per registered model |
| Services | `GET /api/v1/system/services` | `nexusflow.stack` process table (state, port, memory) |
| Analytics | `GET /api/v1/analytics/overview` | KPIs today vs previous day, totals, fraud, data quality |
| | `GET /api/v1/analytics/revenue?days=` or `?start=&end=` | `marts.mart_daily_kpis` (last N days or an explicit date range) |
| | `GET /api/v1/analytics/orders?day=&status=&fraud_only=&limit=` | drill-down: the orders behind one day (`marts.fct_orders`) |
| | `GET /api/v1/analytics/funnel?days=` | `marts.mart_conversion_funnel` |
| | `GET /api/v1/analytics/products?days=&limit=&sort=` | `marts.mart_product_performance` |
| | `GET /api/v1/analytics/payments?days=` | `marts.mart_payment_methods`, `marts.fct_payments` |
| | `GET /api/v1/analytics/customers?limit=&search=` | `marts.dim_customers` |
| | `GET /api/v1/analytics/customers/{id}` | profile, daily activity, orders, latest features |
| | `GET /api/v1/analytics/fraud?days=` | `marts.mart_fraud_daily`, `marts.fct_orders` |
| | `GET /api/v1/analytics/realtime-windows?limit=` | Spark Gold `metrics_1min` (event time) |
| | `GET /api/v1/analytics/edits` | live edit activity, revert risk and confirmed outcomes |
| Sources | `GET /api/v1/sources` | the current source and every connector: LIVE, BATCH, SYNTHETIC or DISCONNECTED, last success, last error, counts |
| | `POST /api/v1/ingest/{provider}` | signed webhooks: `shopify`, `woocommerce`, `stripe`, `generic`. Port 18010 serves only this and `/healthz` |
| | `GET /api/v1/shopify/status`, `/deliveries`, `/analytics` | connection, webhook deliveries, orders, refunds, stock, revenue |
| Live | `GET /api/v1/realtime`, `WS /ws/live` (push every 2 s) | in-process Kafka consumer (processing time) |
| Predictions | `POST /api/v1/predict/fraud` | Feast online `customer_profile` + request facts → fraud champion |
| | `POST /api/v1/predict/edit`, `POST /api/v1/predict/card` | edit-revert and card-fraud champions |
| | `POST /api/v1/outcomes`, `GET /api/v1/outcomes/summary` | confirmed outcomes from authorized users, and how predictions compare with them |
| | `GET /api/v1/predict/purchase/{customer_id}` | Feast online `customer_activity` → purchase champion |
| | `GET /api/v1/predict/purchase?limit=` | batch-scores the newest feature snapshot |
| | `GET /api/v1/predictions/recent`, `/predictions/stats` | `monitoring.predictions` (with labels when they arrive) |
| Registry | `GET /api/v1/models`, `GET /api/v1/models/{name}/compare?a=&b=`, `GET /api/v1/models/{name}/history`, `POST /api/v1/models/{name}/promote`, `POST /api/v1/models/{name}/rollback` (admin) | MLflow registry (aliases `champion`, `challenger`), champion history and rollback: see [ML_PIPELINE.md](ML_PIPELINE.md#rollback-and-champion-history) |
| Monitoring | `GET /api/v1/monitoring/data-quality`, `POST …/data-quality/run` | `monitoring.dq_results` |
| | `GET /api/v1/monitoring/drift`, `POST …/drift/run` | `monitoring.drift_reports` |
| | `GET /api/v1/monitoring/alerts`, `POST …/alerts/{id}/ack` | `monitoring.alerts` |
| | `GET /api/v1/monitoring/streaming` | `monitoring.stream_progress` (Spark listener) |
| | `GET /api/v1/monitoring/ingestion` | received, processed, rejected, duplicate and late records, lag and freshness |
| | `GET /api/v1/monitoring/components` | Kafka, Spark, PostgreSQL, dbt, Feast, MLflow and API: state and last activity |
| | `GET /api/v1/monitoring/kafka` | topic offsets |
| | `GET /api/v1/monitoring/kafka/history?minutes=` | Kafka records/s per topic and Spark's lag per query over time (Prometheus range queries) |
| | `GET /api/v1/monitoring/timeline?hours=` | failures and recoveries: alerts, failed flow runs and the next successful run, Spark query restarts (new run ids) |
| | `GET /api/v1/monitoring/quarantine` | `raw.quarantine` |
| | `GET /api/v1/monitoring/flows` | Prefect REST API |

Missing data returns `503` with what to run (for example "train the models first"), invalid input
returns `422`, unknown customers or versions `404`.

## Serving design

- **Same features in training and serving.** Both models read the Feast feature services used for
  training (`purchase_model_v1`, `fraud_model_v1`), and the fraud model's inputs are built by
  `nexusflow.ml.features.fraud_frame` in both places.
- **Champion reload.** The API resolves the `champion` alias at most once a minute and reloads
  the model only when the alias moved, so a promotion from the dashboard takes effect within a
  minute without a restart.
- **Every prediction is logged** (model version, inputs, score, decision, latency) in
  `monitoring.predictions`; drift monitoring and the live fraud-performance report read it.
- **Real-time fraud scoring.** The live Kafka consumer keeps per-session context (views, cart
  additions, session start, failed attempts per order) and scores every `payment_completed` event
  exactly as `POST /predict/fraud` would. When the delayed label arrives, the logged decision is
  joined with it to measure precision and recall in production.
- **Reasons** returned with a fraud score are descriptive comparisons with the customer's history
  (foreign country, new device, amount versus average, failed attempts), not a model explanation.

## Dashboard

React 18, TypeScript, Vite, Tailwind and Recharts, in a dark black/green/red theme. 18 pages:

| Group | Pages |
|---|---|
| Business | Overview, Live stream, Revenue, Conversion funnel, Products, Customers (with a customer detail page), Payments |
| Risk & ML | Fraud monitoring, Fraud scoring, Purchase propensity, Model registry (promotion, rollback, version comparison with reliability curves), Model performance, Drift |
| Platform | Pipeline health (time window; Kafka throughput, Spark lag, micro-batch duration, failure/recovery timeline), Data quality, Quarantine, Alerts |

Every data view handles loading, empty, error (with retry) and stale-data states; the live pages
show a reconnecting banner when the WebSocket drops and reconnect with back-off. Status is never
shown by colour alone: badges carry an icon and a label. Chart colours follow a validated
categorical order on the dark surface (green, blue, amber, violet: CVD-separation and contrast
checks pass); red is reserved for fraud, failures and critical alerts.

**Interaction.** Revenue takes a date range (presets or from/to). Clicking a bar or row on Revenue,
or a day on the fraud-rate chart, opens the orders behind that day.

**Automated UI check** (`frontend/scripts/ui-smoke.mjs`, no test framework). Node's built-in
WebSocket drives headless Chrome through the DevTools protocol. It opens all 17 routes as a signed-in
user (a short-lived token, no password) and saves a full-page screenshot of each. It fails on an
uncaught exception, a missing heading or a page still loading after 20 s; with `--strict` it also
fails on any error panel.

- **Locally, with data:** `python scripts/ci.py ui` (strict). 17/17 passed on 2026-12-26.
- **In CI:** it runs after the integration tests against an empty warehouse, so pages show their
  empty and error states. It is not strict there, and the screenshots are uploaded as an artifact.

Development: `cd frontend && npm install && npm run dev` (http://127.0.0.1:15173, proxied to the
API). Production build: `npm run build`; the API serves `frontend/dist`.
