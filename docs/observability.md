# Observability (U3)

```mermaid
flowchart LR
  K[(Kafka)] & PG[(PostgreSQL)] & SP[Spark progress<br/>monitoring.stream_progress] & PR[processes] --> COL[PlatformCollector<br/>in the API]
  REQ[HTTP middleware + scoring] --> REG[(Prometheus registry)]
  COL --> REG --> M["/metrics (loopback only)"]
  M -->|scrape 15 s| P[Prometheus :19090<br/>14 alert rules]
  P --> G[Grafana :13000<br/>NexusFlow platform dashboard]
```

`python -m nexusflow.stack up observability` starts Prometheus (127.0.0.1:19090) and Grafana
(http://127.0.0.1:13000, user `admin`, password `GRAFANA_ADMIN_PASSWORD` in `.env`). Grafana needs
about 800 MB of RAM on this machine, so run the group when you need it.

## Metrics (all read from the running platform)

| Area | Metrics |
|---|---|
| API | `nexusflow_http_requests_total{method,route,status}`, `nexusflow_http_request_duration_seconds` (histogram; route templates keep label cardinality low), `nexusflow_model_scoring_seconds{model}` |
| Kafka | `nexusflow_kafka_topic_messages`, `_end_offset`, `_partitions{topic}`, `nexusflow_kafka_brokers` |
| Spark | `nexusflow_spark_kafka_lag_records{query}` (Kafka end offsets minus the offsets in the query's last progress report: Spark keeps offsets in checkpoints, not consumer groups), `_last_batch_age_seconds`, `_batch_duration_seconds`, `_input/processed_rows_per_second`, `_rows_dropped_by_watermark`, `_state_rows`, `_query_running` |
| Data quality | `nexusflow_dq_check_status{check}` (0 pass, 1 warn, 2 fail), `nexusflow_dq_check_value`, `nexusflow_quarantine_records_last_hour` |
| PostgreSQL | `nexusflow_postgres_up`, `_connections`, `_active_queries`, `_longest_query_seconds`, `_cache_hit_ratio`, `_database_bytes` |
| ML | `nexusflow_predictions_last_15m{model,version,decision}`, `nexusflow_prediction_mean_score_last_15m`, `nexusflow_drift_psi{model,kind}`, `nexusflow_drift_status`, `nexusflow_open_alerts` |
| System | `nexusflow_service_up/memory_bytes/cpu_percent{service}`, `nexusflow_host_cpu_percent`, `nexusflow_host_memory_available_bytes` |
| Self-check | `nexusflow_collector_up{source}`: a source that cannot be read is reported as 0 instead of failing the scrape |

`/metrics` needs no token (scrapers do not log in) but answers only clients in `METRICS_ALLOWED_CLIENTS`
(loopback by default).

## Alerts (`infra/observability/alerts.yml`)

| Alert | Condition |
|---|---|
| NexusFlowAPIDown | scrape fails for 1 min |
| PlatformServiceDown | postgres, kafka, spark-streaming or api not running for 2 min |
| MetricsSourceUnavailable | Kafka or PostgreSQL unreadable for 2 min |
| SparkQueryStalled | lag > 0 **and** no micro-batch for 5 min (idle without lag is not an alert) |
| SparkConsumerLagHigh | lag > 50,000 records for 10 min |
| SparkQueryFailed | a query no longer reports itself running for 3 min |
| DeadLetterSpike | > 500 records dead-lettered in 10 min |
| QuarantineSpike | > 1,000 records quarantined in the last hour |
| DataQualityCheckFailed | any check failing for 5 min |
| ModelDataDrift | data-drift alert for 15 min |
| AbnormalPredictionDistribution | prediction-drift alert, or the fraud model flagging > 20 % of 50+ recent payments |
| APIHighErrorRate | > 5 % of requests are 5xx for 5 min |
| APILatencyHigh | p95 > 2 s for 10 min |
| HostMemoryLow | < 5 % of host memory available |

Every rule is unit-tested with `promtool test rules tests/observability/alerts_test.yml` (in CI and
`scripts/ci.py observability`). `scripts/verify_alerts.py` induces real failures on the running
platform and records which alerts fired in `benchmarks/results/alerts_verification.json`.

## Dashboard

`infra/observability/build_dashboard.py` generates `grafana/dashboards/nexusflow-platform.json`
(30 panels: pipeline, API, PostgreSQL, ML and data quality, system, firing alerts). Grafana loads it
through file provisioning; CI fails if the committed JSON differs from the generator's output.

## Verification on the running platform (2026-12-26, `scripts/verify_alerts.py`)

| Induced failure | Alert | Fired after |
|---|---|---|
| 4,000-event surge with 40 % missing fields and 10 % bad timestamps | DeadLetterSpike | 115 s (first run; in the recorded run the alert was still active from that surge) |
| same surge, loaded into the warehouse (1-hour invalid rate 46 %) | QuarantineSpike | 319 s (includes its 5-minute `for`) |
| same | DataQualityCheckFailed | already firing when checked: its 5-minute `for` elapsed during the previous step |
| Spark stopped while 2,000 events arrive | SparkQueryStalled | 211 s |
| API process stopped | NexusFlowAPIDown | 76 s; cleared 11 s after the API restarted |

Raw results: `benchmarks/results/alerts_verification.json`.
