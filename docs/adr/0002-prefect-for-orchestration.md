# ADR 0002: Prefect for orchestration

- Status: Accepted. Replaces Airflow. Original entry: D15.

## Context

Airflow does not run natively on Windows, and the platform no longer uses containers (ADR 0001).

## Decision

Prefect 3, with these scheduled deployments:

- hourly load, quality gate, dbt build and Gold;
- daily training;
- hourly feature materialization;
- monitoring every 30 minutes.

They have retries, timeouts, parameterized backfills and a UI. State is SQLite under `data/prefect`.

## Consequences

- One Python process serves all the flows, with no separate scheduler or worker containers.
- Tasks are Python functions, so the flows call the same code that the CLI and the tests call.
- There are no DAG-level SLA alerts as in Airflow. Freshness and failure alerts come from Prometheus
  (docs/observability.md).
