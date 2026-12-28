"""Prometheus metrics for the whole platform, exposed by the API at ``/metrics``.

Two kinds of metrics:

* **Instrumented in process**: HTTP requests (count, latency histogram, by route template and status)
  and model scoring latency, recorded as requests happen.
* **Collected at scrape time** from the platform's real state (``PlatformCollector``): Kafka topic sizes
  and Spark's lag behind them, Spark micro-batch metrics, DLQ volume, PostgreSQL health, predictions,
  drift and data-quality results, open alerts, live-feed throughput, and CPU/memory per service.
  Collection is cached for a few seconds so frequent scrapes do not hammer PostgreSQL or Kafka, and a
  failing source is reported as ``nexusflow_collector_up{source="..."} 0`` instead of failing the scrape.

Nothing here is sample data: every value is read from Kafka, PostgreSQL, the processes or the API itself.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Iterator
from typing import Any

import psutil
from prometheus_client import CollectorRegistry, Counter, Histogram
from prometheus_client.core import GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

from nexusflow.config import get_settings

log = logging.getLogger("nexusflow.api.metrics")

REGISTRY = CollectorRegistry(auto_describe=True)

HTTP_REQUESTS = Counter(
    "nexusflow_http_requests_total",
    "HTTP requests handled by the API",
    ["method", "route", "status"],
    registry=REGISTRY,
)
HTTP_LATENCY = Histogram(
    "nexusflow_http_request_duration_seconds",
    "API request latency",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
    registry=REGISTRY,
)
SCORING_LATENCY = Histogram(
    "nexusflow_model_scoring_seconds",
    "Online scoring latency (feature lookup + model)",
    ["model"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
    registry=REGISTRY,
)

STATUS_VALUE = {"pass": 0, "ok": 0, "warn": 1, "info": 0, "fail": 2, "alert": 2}
SPARK_QUERIES = ("bronze", "silver", "quarantine", "gold_metrics_1min", "gold_product_5min", "gold_customer_5min")


def _gauge(name: str, doc: str, labels: list[str] | None = None) -> GaugeMetricFamily:
    return GaugeMetricFamily(name, doc, labels=labels or [])


class PlatformCollector(Collector):
    """Reads the platform's state on scrape (cached for ``ttl`` seconds)."""

    def __init__(self, ttl: float = 5.0) -> None:
        self.ttl = ttl
        self._cache: tuple[float, list[Metric]] | None = None
        self._lock = threading.Lock()

    def describe(self) -> Iterator[Metric]:
        return iter(())  # dynamic families; avoid collecting at registration time

    def collect(self) -> Iterator[Metric]:
        with self._lock:
            if self._cache and time.monotonic() - self._cache[0] < self.ttl:
                return iter(self._cache[1])
            metrics: list[Metric] = []
            up = _gauge("nexusflow_collector_up", "1 if the metrics source could be read", ["source"])
            for source, fn in (
                ("kafka", self._kafka),
                ("postgres", self._postgres),
                ("spark", self._spark),
                ("ml", self._ml),
                ("quality", self._quality),
                ("services", self._services),
                ("live_feed", self._live_feed),
                ("sources", self._sources),
                ("disk", self._disk),
                *((("object_store", self._object_store),) if get_settings().storage_backend == "s3" else ()),
            ):
                try:
                    metrics.extend(fn())
                    up.add_metric([source], 1)
                except Exception as exc:  # one broken source must not break the scrape
                    log.debug("metrics source %s failed: %s", source, exc)
                    up.add_metric([source], 0)
            metrics.append(up)
            self._cache = (time.monotonic(), metrics)
            return iter(metrics)

    # -------------------------------------------------------------- sources

    def _kafka(self) -> list[Metric]:
        from confluent_kafka import Consumer, TopicPartition

        from nexusflow.events.schema import Topics

        c = Consumer(
            {
                "bootstrap.servers": get_settings().kafka_bootstrap,
                "group.id": "nexusflow-metrics",
                "socket.timeout.ms": 3000,
            }
        )
        try:
            meta = c.list_topics(timeout=3)
            size = _gauge("nexusflow_kafka_topic_messages", "Messages retained in the topic", ["topic"])
            end = _gauge("nexusflow_kafka_topic_end_offset", "Sum of partition end offsets", ["topic"])
            partitions = _gauge("nexusflow_kafka_topic_partitions", "Partitions per topic", ["topic"])
            self._ends: dict[str, dict[str, int]] = {}
            for t in (*Topics.INGEST, Topics.DLQ, Topics.LABELS):
                if t not in meta.topics:
                    continue
                marks = {
                    str(p): c.get_watermark_offsets(TopicPartition(t, p), timeout=3) for p in meta.topics[t].partitions
                }
                self._ends[t] = {p: hi for p, (_, hi) in marks.items()}
                size.add_metric([t], sum(hi - lo for lo, hi in marks.values()))
                end.add_metric([t], sum(hi for _, hi in marks.values()))
                partitions.add_metric([t], len(marks))
            brokers = _gauge("nexusflow_kafka_brokers", "Brokers in the cluster metadata")
            brokers.add_metric([], len(meta.brokers))
            return [size, end, partitions, brokers]
        finally:
            c.close()

    def _postgres(self) -> list[Metric]:
        from nexusflow.api import db

        up = _gauge("nexusflow_postgres_up", "1 if PostgreSQL answers")
        row = db.one(
            "SELECT (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()) AS connections, "
            "(SELECT count(*) FROM pg_stat_activity WHERE state = 'active' "
            "  AND datname = current_database()) AS active, "
            "pg_database_size(current_database()) AS size_bytes, "
            "coalesce((SELECT extract(epoch FROM max(now() - query_start)) FROM pg_stat_activity "
            "  WHERE state = 'active' AND datname = current_database() AND pid <> pg_backend_pid()), 0) AS longest, "
            "(SELECT round(sum(blks_hit)::numeric / nullif(sum(blks_hit + blks_read), 0), 4) FROM pg_stat_database "
            "  WHERE datname = current_database()) AS cache_hit"
        )
        up.add_metric([], 1)
        out: list[Metric] = [up]
        for name, key, doc in (
            ("nexusflow_postgres_connections", "connections", "Connections to the warehouse database"),
            ("nexusflow_postgres_active_queries", "active", "Queries currently executing"),
            ("nexusflow_postgres_database_bytes", "size_bytes", "Warehouse database size"),
            ("nexusflow_postgres_longest_query_seconds", "longest", "Age of the longest-running active query"),
            ("nexusflow_postgres_cache_hit_ratio", "cache_hit", "Buffer cache hit ratio"),
        ):
            g = _gauge(name, doc)
            g.add_metric([], float(row[key] or 0) if row else 0.0)
            out.append(g)
        return out

    def _spark(self) -> list[Metric]:
        from nexusflow.api import db

        rows = db.rows(
            "SELECT DISTINCT ON (query_name) query_name, extract(epoch FROM now() - batch_timestamp) AS age, "
            "batch_duration_ms, num_input_rows, input_rows_per_second, processed_rows_per_second, "
            "rows_dropped_by_watermark, state_rows, raw->'sources'->0->>'endOffset' AS end_offset "
            "FROM monitoring.stream_progress ORDER BY query_name, batch_timestamp DESC"
        )
        status = {
            r["query_name"]: r["status"] for r in db.rows("SELECT query_name, status FROM monitoring.stream_status")
        }
        fams = {
            "age": _gauge(
                "nexusflow_spark_last_batch_age_seconds", "Seconds since the query's last micro-batch", ["query"]
            ),
            "dur": _gauge("nexusflow_spark_batch_duration_seconds", "Duration of the last micro-batch", ["query"]),
            "rows": _gauge("nexusflow_spark_batch_input_rows", "Input rows in the last micro-batch", ["query"]),
            "in": _gauge("nexusflow_spark_input_rows_per_second", "Arrival rate (last batch)", ["query"]),
            "proc": _gauge("nexusflow_spark_processed_rows_per_second", "Processing rate (last batch)", ["query"]),
            "late": _gauge("nexusflow_spark_rows_dropped_by_watermark", "Late rows dropped (last batch)", ["query"]),
            "state": _gauge("nexusflow_spark_state_rows", "Rows held in streaming state", ["query"]),
            "running": _gauge("nexusflow_spark_query_running", "1 if the query reported itself running", ["query"]),
            "lag": _gauge(
                "nexusflow_spark_kafka_lag_records", "Kafka records not yet processed by the query", ["query"]
            ),
        }
        ends = getattr(self, "_ends", {})
        for r in rows:
            q = r["query_name"]
            fams["age"].add_metric([q], float(r["age"] or 0))
            fams["dur"].add_metric([q], float(r["batch_duration_ms"] or 0) / 1000)
            fams["rows"].add_metric([q], float(r["num_input_rows"] or 0))
            fams["in"].add_metric([q], float(r["input_rows_per_second"] or 0))
            fams["proc"].add_metric([q], float(r["processed_rows_per_second"] or 0))
            fams["late"].add_metric([q], float(r["rows_dropped_by_watermark"] or 0))
            fams["state"].add_metric([q], float(r["state_rows"] or 0))
            fams["running"].add_metric([q], 1.0 if status.get(q) == "running" else 0.0)
            if r["end_offset"] and q in ("bronze", "silver", "quarantine") and ends:
                done = json.loads(r["end_offset"])
                lag = sum(
                    hi - int(done.get(t, {}).get(p, 0))
                    for t, parts in ends.items()
                    if t in done
                    for p, hi in parts.items()
                )
                fams["lag"].add_metric([q], float(max(lag, 0)))
        return list(fams.values())

    def _ml(self) -> list[Metric]:
        from nexusflow.api import db

        preds = _gauge(
            "nexusflow_predictions_last_15m",
            "Predictions logged in the last 15 minutes",
            ["model", "version", "decision"],
        )
        mean = _gauge("nexusflow_prediction_mean_score_last_15m", "Mean score of recent predictions", ["model"])
        for r in db.rows(
            "SELECT model_name, model_version, coalesce(decision, false) AS decision, count(*) AS n "
            "FROM monitoring.predictions WHERE predicted_at > now() - interval '15 minutes' GROUP BY 1, 2, 3"
        ):
            preds.add_metric([r["model_name"], r["model_version"], "positive" if r["decision"] else "negative"], r["n"])
        for r in db.rows(
            "SELECT model_name, avg(score) AS m FROM monitoring.predictions "
            "WHERE predicted_at > now() - interval '15 minutes' GROUP BY 1"
        ):
            mean.add_metric([r["model_name"]], float(r["m"]))
        psi = _gauge("nexusflow_drift_psi", "Latest PSI (max over features for data drift)", ["model", "kind"])
        drift = _gauge("nexusflow_drift_status", "Latest drift status: 0 ok, 1 warn, 2 alert", ["model", "kind"])
        for r in db.rows(
            "SELECT DISTINCT ON (model_name, kind) model_name, kind, status, summary FROM monitoring.drift_reports "
            "ORDER BY model_name, kind, created_at DESC"
        ):
            value = r["summary"].get("max_psi", r["summary"].get("psi"))
            if value is not None:
                psi.add_metric([r["model_name"], r["kind"]], float(value))
            drift.add_metric([r["model_name"], r["kind"]], STATUS_VALUE.get(r["status"], 1))
        alerts = _gauge("nexusflow_open_alerts", "Unacknowledged alerts", ["source", "severity"])
        for r in db.rows(
            "SELECT source, severity, count(*) AS n FROM monitoring.alerts WHERE acknowledged_at IS NULL GROUP BY 1, 2"
        ):
            alerts.add_metric([r["source"], r["severity"]], r["n"])
        return [preds, mean, psi, drift, alerts]

    def _quality(self) -> list[Metric]:
        from nexusflow.api import db

        status = _gauge("nexusflow_dq_check_status", "Latest data-quality result: 0 pass, 1 warn, 2 fail", ["check"])
        value = _gauge("nexusflow_dq_check_value", "Latest measured value of the check", ["check"])
        for r in db.rows(
            "SELECT DISTINCT ON (check_name) check_name, status, value FROM monitoring.dq_results "
            "ORDER BY check_name, checked_at DESC"
        ):
            status.add_metric([r["check_name"]], STATUS_VALUE.get(r["status"], 1))
            if r["value"] is not None:
                value.add_metric([r["check_name"]], float(r["value"]))
        quarantined = _gauge("nexusflow_quarantine_records_last_hour", "Records quarantined in the last hour")
        row = db.one("SELECT count(*) AS n FROM raw.quarantine WHERE kafka_ts > now() - interval '1 hour'")
        quarantined.add_metric([], row["n"] if row else 0)
        return [status, value, quarantined]

    def _services(self) -> list[Metric]:
        from nexusflow.stack import SERVICES

        s = get_settings()
        up = _gauge("nexusflow_service_up", "1 if the platform service is running", ["service"])
        mem = _gauge("nexusflow_service_memory_bytes", "Resident memory of the service process tree", ["service"])
        cpu = _gauge("nexusflow_service_cpu_percent", "CPU use of the service process tree", ["service"])
        for name, svc in SERVICES.items():
            up.add_metric([name], 1.0 if svc.running(s) else 0.0)
            proc = svc.process(s) if name != "postgres" else None
            if proc is None:
                continue
            try:
                family = [proc, *proc.children(recursive=True)]
                mem.add_metric([name], float(sum(p.memory_info().rss for p in family)))
                cpu.add_metric([name], float(sum(p.cpu_percent(interval=None) for p in family)))
            except psutil.Error:
                continue
        host_cpu = _gauge("nexusflow_host_cpu_percent", "Host CPU utilisation")
        host_cpu.add_metric([], psutil.cpu_percent(interval=None))
        host_mem = _gauge("nexusflow_host_memory_available_bytes", "Host memory available")
        host_mem.add_metric([], float(psutil.virtual_memory().available))
        host_total = _gauge("nexusflow_host_memory_total_bytes", "Host memory installed")
        host_total.add_metric([], float(psutil.virtual_memory().total))
        return [up, mem, cpu, host_cpu, host_mem, host_total]

    def _sources(self) -> list[Metric]:
        from nexusflow.api import db

        labels = ["source", "mode"]
        ok = _gauge("nexusflow_source_ok", "0 while the source cannot be reached", labels)
        age = _gauge("nexusflow_source_last_success_age_seconds", "Seconds since the source last delivered", labels)
        for r in db.rows(
            "SELECT source, mode, status, extract(epoch FROM now() - last_success_at) AS age "
            "FROM monitoring.source_state"
        ):
            ok.add_metric([r["source"], r["mode"]], 0.0 if r["status"] == "disconnected" else 1.0)
            if r["age"] is not None:
                age.add_metric([r["source"], r["mode"]], float(r["age"]))
        return [ok, age]

    def _disk(self) -> list[Metric]:
        s = get_settings()
        usage = psutil.disk_usage(str(s.data_dir))
        free = _gauge("nexusflow_data_disk_free_bytes", "Free space on the drive that holds the data directory")
        free.add_metric([], float(usage.free))
        total = _gauge("nexusflow_data_disk_total_bytes", "Size of the drive that holds the data directory")
        total.add_metric([], float(usage.total))
        logs = _gauge("nexusflow_log_bytes", "Size of the services' log files, rotated ones included")
        logs.add_metric([], float(sum(f.stat().st_size for f in (s.data_dir / "run").glob("*.log*"))))
        return [free, total, logs]

    def _object_store(self) -> list[Metric]:
        from nexusflow.objectstore import StorageError, probe

        up = _gauge("nexusflow_object_store_up", "1 if an object can be written, read and deleted")
        try:
            probe(get_settings())
            up.add_metric([], 1.0)
        except StorageError as exc:
            log.warning("object store: %s", exc)
            up.add_metric([], 0.0)
        return [up]

    def _live_feed(self) -> list[Metric]:
        from nexusflow.api.live import feed

        snap: dict[str, Any] = feed.snapshot()
        connected = _gauge("nexusflow_live_feed_connected", "1 if the API's Kafka consumer is connected")
        connected.add_metric([], 1.0 if snap["connected"] else 0.0)
        rate = _gauge("nexusflow_live_feed_records_per_second", "Records/s arriving in Kafka (last minute)")
        rate.add_metric([], float(snap["records_per_second_1m"]))
        totals = _gauge("nexusflow_live_feed_events_seen", "Events seen by the live feed since API start", ["kind"])
        for kind in ("events", "invalid", "payments_scored", "payments_flagged"):
            totals.add_metric([kind], float(snap["totals"].get(kind, 0)))
        return [connected, rate, totals]


# Kafka must be collected before Spark (Spark's lag uses the end offsets), which the order above ensures.
REGISTRY.register(PlatformCollector())


def route_template(request: Any) -> str:
    """Route path template (e.g. /api/v1/analytics/customers/{customer_id}) to keep label cardinality low."""
    route = request.scope.get("route")
    path = getattr(route, "path", None)
    if path:
        return str(path)
    return "/assets" if request.url.path.startswith("/assets") else "unmatched"
