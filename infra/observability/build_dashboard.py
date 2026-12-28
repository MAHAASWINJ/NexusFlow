"""Generate the Grafana dashboard JSON (grafana/dashboards/nexusflow-platform.json) from compact panel specs.

    python infra/observability/build_dashboard.py

Every panel is a PromQL query over metrics the API exports; there are no static or sample values.
"""

from __future__ import annotations

import json
from pathlib import Path

GREEN, BLUE, AMBER, VIOLET, RED = "#1f9d4c", "#3987e5", "#c98500", "#9085e9", "#d03b3b"
OUT = Path(__file__).resolve().parent / "grafana" / "dashboards" / "nexusflow-platform.json"
DS = {"type": "prometheus", "uid": "nexusflow-prometheus"}
LOKI = {"type": "loki", "uid": "nexusflow-loki"}

panels: list[dict] = []
_y = 0
_x = 0
_id = 0


def row(title: str) -> None:
    global _y, _x, _id
    if _x:
        _y += 8
        _x = 0
    _id += 1
    panels.append(
        {"type": "row", "title": title, "id": _id, "collapsed": False, "gridPos": {"x": 0, "y": _y, "w": 24, "h": 1}}
    )
    _y += 1


def panel(
    title: str,
    targets: list[tuple[str, str]],
    *,
    kind: str = "timeseries",
    unit: str = "short",
    width: int = 8,
    color: str = GREEN,
    thresholds: list[tuple[float, str]] | None = None,
    description: str = "",
    height: int = 8,
    datasource: dict[str, str] = DS,
) -> None:
    global _x, _y, _id
    if _x + width > 24:
        _x = 0
        _y += height
    _id += 1
    steps = [{"color": color, "value": None}] + [{"color": c, "value": v} for v, c in (thresholds or [])]
    field = {
        "unit": unit,
        "color": {"mode": "fixed", "fixedColor": color}
        if len(targets) == 1 and kind == "timeseries"
        else {"mode": "thresholds" if kind == "stat" else "palette-classic"},
        "thresholds": {"mode": "absolute", "steps": steps},
    }
    if kind == "timeseries":
        field["custom"] = {"lineWidth": 2, "fillOpacity": 12, "showPoints": "never"}
    p = {
        "id": _id,
        "type": kind,
        "title": title,
        "description": description,
        "datasource": datasource,
        "gridPos": {"x": _x, "y": _y, "w": width, "h": height},
        "fieldConfig": {"defaults": field, "overrides": []},
        "targets": [
            {"refId": chr(65 + i), "expr": expr, "legendFormat": legend, "datasource": datasource}
            for i, (expr, legend) in enumerate(targets)
        ],
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}}
        if kind == "timeseries"
        else {
            "reduceOptions": {"calcs": ["lastNotNull"]},
            "colorMode": "value",
            "graphMode": "area" if kind == "stat" else "none",
        },
    }
    if kind == "logs":
        p["options"] = {"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending", "enableLogDetails": True}
    panels.append(p)
    _x += width


row("Pipeline: Kafka and Spark")
panel(
    "Kafka ingest rate (records/s)",
    [
        (
            "sum by (topic) (rate(nexusflow_kafka_topic_end_offset"
            '{topic=~"ecommerce.activity|ecommerce.transactions"}[2m]))',
            "{{topic}}",
        )
    ],
    width=8,
    unit="ops",
)
panel(
    "Spark lag behind Kafka (records)",
    [("nexusflow_spark_kafka_lag_records", "{{query}}")],
    width=8,
    description="Kafka end offsets minus the offsets each query has committed in its checkpoint.",
)
panel("Spark micro-batch duration", [("nexusflow_spark_batch_duration_seconds", "{{query}}")], unit="s", width=8)
panel(
    "Spark processing rate (rows/s)", [("nexusflow_spark_processed_rows_per_second", "{{query}}")], unit="ops", width=8
)
panel(
    "Late rows dropped by watermark (last batch)", [("nexusflow_spark_rows_dropped_by_watermark", "{{query}}")], width=8
)
panel(
    "Dead-letter growth (10 min)",
    [('increase(nexusflow_kafka_topic_end_offset{topic="ecommerce.dlq"}[10m])', "DLQ")],
    width=8,
    color=RED,
)
panel(
    "Quarantined (last hour)",
    [("nexusflow_quarantine_records_last_hour", "records")],
    kind="stat",
    width=6,
    thresholds=[(100, AMBER), (1000, RED)],
)
panel(
    "Seconds since last Silver batch",
    [('nexusflow_spark_last_batch_age_seconds{query="silver"}', "silver")],
    kind="stat",
    unit="s",
    width=6,
    description="High is only a problem when there is lag (see SparkQueryStalled).",
)
panel(
    "Live feed (records/s)", [("nexusflow_live_feed_records_per_second", "records/s")], kind="stat", unit="ops", width=6
)
panel("Kafka brokers", [("nexusflow_kafka_brokers", "brokers")], kind="stat", width=6)

row("API")
panel(
    "Requests/s by status",
    [("sum by (status) (rate(nexusflow_http_requests_total[2m]))", "{{status}}")],
    unit="reqps",
    width=8,
)
panel(
    "Latency p50 / p95 / p99",
    [
        ("histogram_quantile(0.50, sum by (le) (rate(nexusflow_http_request_duration_seconds_bucket[5m])))", "p50"),
        ("histogram_quantile(0.95, sum by (le) (rate(nexusflow_http_request_duration_seconds_bucket[5m])))", "p95"),
        ("histogram_quantile(0.99, sum by (le) (rate(nexusflow_http_request_duration_seconds_bucket[5m])))", "p99"),
    ],
    unit="s",
    width=8,
)
panel(
    "Error ratio (5xx)",
    [
        (
            'sum(rate(nexusflow_http_requests_total{status=~"5.."}[5m]))'
            " / sum(rate(nexusflow_http_requests_total[5m]))",
            "5xx",
        )
    ],
    kind="stat",
    unit="percentunit",
    width=4,
    thresholds=[(0.01, AMBER), (0.05, RED)],
)
panel(
    "Model scoring p95",
    [("histogram_quantile(0.95, sum by (le, model) (rate(nexusflow_model_scoring_seconds_bucket[5m])))", "{{model}}")],
    unit="s",
    width=4,
    kind="stat",
)

row("PostgreSQL")
panel("PostgreSQL up", [("nexusflow_postgres_up", "up")], kind="stat", width=4, color=RED, thresholds=[(1, GREEN)])
panel(
    "Connections",
    [("nexusflow_postgres_connections", "connections"), ("nexusflow_postgres_active_queries", "active")],
    width=7,
)
panel("Longest running query", [("nexusflow_postgres_longest_query_seconds", "seconds")], unit="s", width=5)
panel(
    "Cache hit ratio",
    [("nexusflow_postgres_cache_hit_ratio", "hit ratio")],
    kind="stat",
    unit="percentunit",
    width=4,
    color=RED,
    thresholds=[(0.9, AMBER), (0.98, GREEN)],
)
panel("Database size", [("nexusflow_postgres_database_bytes", "size")], kind="stat", unit="bytes", width=4)

row("ML and data quality")
panel(
    "Predictions (last 15 min)",
    [("sum by (model, decision) (nexusflow_predictions_last_15m)", "{{model}} {{decision}}")],
    width=8,
)
panel(
    "Mean prediction score (15 min)",
    [("nexusflow_prediction_mean_score_last_15m", "{{model}}")],
    width=8,
    unit="percentunit",
)
panel(
    "Drift PSI (latest)",
    [("nexusflow_drift_psi", "{{model}} {{kind}}")],
    width=8,
    thresholds=[(0.1, AMBER), (0.25, RED)],
)
panel(
    "Data-quality checks (0 pass, 1 warn, 2 fail)",
    [("nexusflow_dq_check_status", "{{check}}")],
    kind="stat",
    width=16,
    thresholds=[(1, AMBER), (2, RED)],
)
panel("Open alerts", [("sum(nexusflow_open_alerts)", "open")], kind="stat", width=8, thresholds=[(1, AMBER), (10, RED)])

row("System")
panel(
    "Services up", [("nexusflow_service_up", "{{service}}")], kind="stat", width=12, color=RED, thresholds=[(1, GREEN)]
)
panel(
    "Host memory available",
    [("nexusflow_host_memory_available_bytes", "available")],
    unit="bytes",
    width=6,
    kind="stat",
    color=RED,
    thresholds=[(500_000_000, AMBER), (1_000_000_000, GREEN)],
)
panel(
    "Host CPU",
    [("nexusflow_host_cpu_percent", "cpu")],
    unit="percent",
    width=6,
    kind="stat",
    thresholds=[(70, AMBER), (90, RED)],
)
panel("Memory by service", [("nexusflow_service_memory_bytes", "{{service}}")], unit="bytes", width=12)
panel("CPU by service", [("nexusflow_service_cpu_percent", "{{service}}")], unit="percent", width=12)

panel(
    "Free space on the data drive",
    [("nexusflow_data_disk_free_bytes", "free")],
    unit="bytes",
    width=6,
    kind="stat",
    color=RED,
    thresholds=[(5_000_000_000, AMBER), (15_000_000_000, GREEN)],
)
panel("Log files", [("nexusflow_log_bytes", "size")], unit="bytes", width=6, kind="stat")
panel(
    "Sources reachable",
    [("nexusflow_source_ok", "{{source}}")],
    kind="stat",
    width=12,
    color=RED,
    thresholds=[(1, GREEN)],
)

row("Logs (Loki)")
panel(
    "Warnings and errors per service (5 min)",
    [('sum by (service, level) (count_over_time({level=~"warning|error|critical"}[5m]))', "{{service}} {{level}}")],
    width=24,
    height=6,
    datasource=LOKI,
)
panel(
    "Warnings and errors",
    [('{level=~"warning|error|critical"}', "")],
    kind="logs",
    width=24,
    height=10,
    datasource=LOKI,
)

row("Alerts")
panel(
    "Firing alerts", [('ALERTS{alertstate="firing"}', "{{alertname}} {{severity}}")], kind="table", width=24, height=7
)

dashboard = {
    "uid": "nexusflow-platform",
    "title": "NexusFlow platform",
    "tags": ["nexusflow"],
    "timezone": "utc",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "30s",
    "time": {"from": "now-3h", "to": "now"},
    "panels": panels,
    "editable": True,
    "graphTooltip": 1,
}
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2), encoding="utf-8")
print(f"wrote {OUT} ({sum(p['type'] != 'row' for p in panels)} panels)")
