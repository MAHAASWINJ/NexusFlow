# Warehouse, dbt and orchestration (Phase 4)

## 1. Flow

```mermaid
flowchart LR
  S[(Silver Parquet)] -->|new committed files| L[nexusflow.warehouse.load]
  B[(Bronze: labels topic)] --> L
  Q[(Quarantine Parquet)] --> L
  L --> RAW[(PostgreSQL raw.*)]
  RAW --> DQ{data-quality gate}
  DQ -->|pass| DBT[dbt build: staging → intermediate → marts → features]
  DQ -->|fail| ALERT[monitoring.alerts, pipeline stops]
  DBT --> MARTS[(marts.*)] & FEAT[(features.*)]
  P[Prefect flow warehouse-pipeline, hourly] -.runs.-> L & DQ & DBT & GB[Gold batch, Spark]
```

## 2. Incremental load (`nexusflow/warehouse/load.py`)

| Target | Source | Key | Rule |
|---|---|---|---|
| `raw.events` | Silver (committed files only) | `event_id` | insert, first copy wins: the final de-duplication guard for duplicates more than 15 minutes apart |
| `raw.fraud_labels` | Bronze, `ecommerce.labels` | `order_id` | latest `label_ts` wins (corrections) |
| `raw.quarantine` | quarantine Parquet | Kafka topic/partition/offset | insert once |
| `raw.load_manifest` | — | source + file | which files have been loaded |

Each file is loaded with COPY into a staging table, then `INSERT … ON CONFLICT`, in one transaction
together with its manifest row, so a crash never leaves a file half-loaded and a rerun loads
nothing twice (`test_load_is_incremental_and_idempotent`).

## 3. dbt project (`warehouse/dbt`)

Run with `python -m nexusflow.warehouse.dbt build` (credentials come from `.env`; `profiles.yml`
only reads environment variables).

| Layer (schema) | Models |
|---|---|
| staging (views) | `stg_events`, `stg_fraud_labels`, `stg_quarantine` (with an error category) |
| intermediate | `int_orders` (order lifecycle and status), `int_sessions` (funnel flags), `int_customer_daily` |
| marts (core) | `dim_customers`, `dim_products`, `dim_date`, `fct_orders` (with fraud label), `fct_payments`, `fct_events` (incremental on `loaded_at`) |
| marts (analytics) | `mart_daily_kpis`, `mart_conversion_funnel`, `mart_product_performance`, `mart_payment_methods`, `mart_fraud_daily`, `mart_data_quality_daily` |
| features | `feat_customer_daily` (purchase model), `feat_transactions` (fraud model) |

**Tests (59):** uniqueness and not-null keys, accepted values, relationships between facts and
dimensions, non-negative amounts, composite-key uniqueness (local generic tests in `macros/`, no
packages to download), source freshness, plus two singular tests:

- `assert_features_are_point_in_time`: recomputes every customer's purchases strictly before
  `feature_ts` and fails if a feature row saw a later purchase;
- `assert_orders_reconcile_with_events`: every completed payment appears as a paid order.

### Point-in-time features

`feat_customer_daily` has one row per customer and day D, built on a dense day grid so window
frames are exact day windows (1, 7, 30 days, to date). Features use activity up to the end of D and
are stamped `feature_ts = D + 1 day 00:00 UTC`. The label (any purchase in D+1…D+7) is only filled
when that whole window is inside the data; otherwise it is null, so the most recent rows can be
scored but never trained on.

`feat_transactions` has one row per completed payment. History features use the customer's events
strictly before the payment and outside the payment's own session. Refunds and cancellations come
after the payment decision and would leak the label, so they are excluded.

## 4. Data-quality checks (`nexusflow/quality.py`)

Results go to `monitoring.dq_results`; failures also create a row in `monitoring.alerts`.

| Check | Warn | Fail |
|---|---|---|
| warehouse freshness (minutes since last load) | 90 | 1,440 |
| invalid-record rate, last hour (rejected ÷ all arrivals), the worst 10 minutes of any origin: catches a sudden surge | 2.5 % | 5 % (`DQ_INVALID_RATE_ALERT`) |
| invalid-record rate, last 24 h: catches slow degradation | 2.5 % | 5 % |
| null required fields | — | any |
| payment integrity (amount > 0, order id) | — | any |
| late-event rate, last 24 h (late data is handled by design; backfills are late by definition) | 5 % | — |
| volume vs 7-day hourly average | < 20 % | — |

The first real run failed the invalid-rate check, correctly: a publisher bug had produced 11,024
future-dated events (burst mode started its simulated clock at "now"), which validation had
quarantined. The publisher was fixed; the gate is what surfaced it.

## 5. Orchestration with Prefect (`orchestration/`)

| Deployment | Schedule | Steps |
|---|---|---|
| `warehouse-pipeline/hourly` | `15 * * * *` | load → quality gate → dbt build → Gold batch (last 2 days) |
| `backfill/manual` | on demand, with `start`/`end` dates | load → Gold batch per date → dbt full refresh |

Started with `python -m nexusflow.stack up orchestration` (Prefect server on 127.0.0.1:14200 plus a
`serve` process; one flow run at a time). Every task retries with a delay, except the quality gate:
a failed check is a data problem, so `retry_condition_fn` stops it from being retried into success.
The Gold batch runs Spark in a child process so its memory is returned when it ends.

**Retries verified** (`test_tasks_retry_after_transient_failures`): with
`NEXUSFLOW_FAIL_ONCE=load_warehouse,dbt_build` the flow completes, and the Prefect API shows both
tasks ran twice and the gate once.

## 6. Why Prefect instead of Airflow (design decision D15)

Airflow does not run natively on Windows (it depends on POSIX-only modules), and the project owner
asked for no Docker. Prefect 3 runs natively, keeps its state in SQLite under `data/prefect`, and
provides what the plan needed from Airflow: scheduled and on-demand runs, retries with delays,
timeouts, parameters for backfills, run history and a web UI. Airflow concepts map directly: DAG →
flow, operator/task → task, schedule → deployment cron, backfill → parameterized deployment run.
