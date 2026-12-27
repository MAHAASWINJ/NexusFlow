"""Data quality, drift, alerts, streaming and orchestration health."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query

from nexusflow.api import db
from nexusflow.api.security import require
from nexusflow.config import ROOT, get_settings

router = APIRouter(prefix="/api/v1/monitoring", tags=["monitoring"], dependencies=[Depends(require("read"))])


@router.get("/data-quality")
def data_quality(history: int = Query(20, ge=1, le=500)) -> dict[str, Any]:
    latest = (
        db.rows(
            "SELECT DISTINCT ON (check_name) check_name, status, value, warn_threshold, fail_threshold, "
            "details, checked_at FROM monitoring.dq_results ORDER BY check_name, checked_at DESC"
        )
        if db.table_exists("monitoring.dq_results")
        else []
    )
    runs = (
        db.rows(
            "SELECT run_id, min(checked_at) AS checked_at, count(*) FILTER (WHERE status = 'fail') AS failed, "
            "count(*) FILTER (WHERE status = 'warn') AS warned, count(*) AS checks FROM monitoring.dq_results "
            "GROUP BY run_id ORDER BY 2 DESC LIMIT %s",
            (history,),
        )
        if latest
        else []
    )
    daily = (
        db.rows("SELECT * FROM marts.mart_data_quality_daily ORDER BY arrival_date")
        if db.table_exists("marts.mart_data_quality_daily")
        else []
    )
    return {"latest": latest, "runs": runs, "daily": daily}


@router.post("/data-quality/run", dependencies=[Depends(require("operate"))])
def run_data_quality() -> list[dict[str, Any]]:
    from nexusflow.quality import run

    return [r.__dict__ for r in run(run_id="api")]


@router.get("/quarantine")
def quarantine(limit: int = Query(50, ge=1, le=500)) -> dict[str, Any]:
    if not db.table_exists("raw.quarantine"):
        return {"reasons": [], "recent": [], "total": 0}
    reasons = db.rows(
        "SELECT errors ->> 0 AS reason, count(*) AS records, max(kafka_ts) AS last_seen "
        "FROM raw.quarantine GROUP BY 1 ORDER BY 2 DESC LIMIT 20"
    )
    recent = db.rows(
        "SELECT source_topic, source_partition, source_offset, event_id, event_type, errors, "
        "left(raw_value, 400) AS raw_value, kafka_ts FROM raw.quarantine ORDER BY kafka_ts DESC LIMIT %s",
        (limit,),
    )
    total = db.one("SELECT count(*) AS n FROM raw.quarantine")
    return {"reasons": reasons, "recent": recent, "total": total["n"] if total else 0}


@router.get("/ingestion")
def ingestion(hours: int = Query(24, ge=1, le=720)) -> dict[str, Any]:
    """What became of the records that arrived: stored, rejected, late, duplicate. By origin, from the warehouse."""
    if not db.table_exists("raw.events"):
        return {"hours": hours, "totals": {}, "by_mode": []}
    by_mode = db.rows(
        "SELECT coalesce(data_mode, 'unknown') AS data_mode, count(*) AS stored, "
        "count(*) FILTER (WHERE is_late) AS late, max(event_ts) AS newest_event "
        "FROM raw.events WHERE kafka_ts > now() - make_interval(hours => %s) GROUP BY 1 ORDER BY 1", (hours,)
    )  # fmt: skip
    other = db.one(
        "SELECT count(*) AS rejected FROM raw.quarantine WHERE kafka_ts > now() - make_interval(hours => %s)", (hours,)
    ) or {}  # fmt: skip
    if db.table_exists("monitoring.stream_progress"):  # Silver drops repeats, so only Spark can count them
        other |= db.one(
            "SELECT coalesce(sum((raw->'stateOperators'->0->'customMetrics'->>'numDroppedDuplicateRows')::bigint), 0) "
            "AS duplicates, coalesce(sum(num_input_rows), 0) AS received FROM monitoring.stream_progress "
            "WHERE query_name = 'silver' AND recorded_at > now() - make_interval(hours => %s)", (hours,),
        ) or {}  # fmt: skip
    live = next((r["late"] for r in by_mode if r["data_mode"] == "live"), 0)
    return {"hours": hours, "by_mode": by_mode, "totals": {"stored": sum(r["stored"] for r in by_mode), "late": live,
                                                         **other}}  # fmt: skip


@router.get("/drift")
def drift(limit: int = Query(30, ge=1, le=500)) -> dict[str, Any]:
    if not db.table_exists("monitoring.drift_reports"):
        return {"latest": [], "history": []}
    latest = db.rows(
        "SELECT DISTINCT ON (model_name, kind) id, model_name, model_version, kind, status, summary, "
        "details, sample_source, sample_rows, created_at FROM monitoring.drift_reports "
        "ORDER BY model_name, kind, created_at DESC"
    )
    history = db.rows(
        "SELECT id, model_name, model_version, kind, status, summary, sample_rows, created_at "
        "FROM monitoring.drift_reports ORDER BY created_at DESC LIMIT %s",
        (limit,),
    )
    return {
        "latest": latest,
        "history": history,
        "thresholds": {"psi_warn": get_settings().drift_psi_warn, "psi_alert": get_settings().drift_psi_alert},
    }


@router.post("/drift/run", dependencies=[Depends(require("operate"))])
def run_drift() -> list[dict[str, Any]]:
    from nexusflow.monitoring.drift import run

    return [r.__dict__ for r in run()]


@router.get("/alerts")
def alerts(include_acknowledged: bool = False, limit: int = Query(100, ge=1, le=1000)) -> list[dict[str, Any]]:
    if not db.table_exists("monitoring.alerts"):
        return []
    cond = "" if include_acknowledged else "WHERE acknowledged_at IS NULL"
    return db.rows(f"SELECT * FROM monitoring.alerts {cond} ORDER BY created_at DESC LIMIT %s", (limit,))


@router.post("/alerts/{alert_id}/ack", dependencies=[Depends(require("operate"))])
def acknowledge(alert_id: int) -> dict[str, Any]:
    if not db.execute(
        "UPDATE monitoring.alerts SET acknowledged_at = now() WHERE id = %s AND acknowledged_at IS NULL", (alert_id,)
    ):
        raise HTTPException(404, "alert not found or already acknowledged")
    return {"acknowledged": alert_id}


@router.get("/streaming")
def streaming(minutes: int = Query(60, ge=1, le=1440)) -> dict[str, Any]:
    if not db.table_exists("monitoring.stream_progress"):
        return {"queries": [], "series": []}
    queries = db.rows(
        "SELECT DISTINCT ON (p.query_name) p.query_name, p.batch_id, p.batch_timestamp, p.num_input_rows, "
        "round(p.processed_rows_per_second::numeric, 1) AS processed_rows_per_second, p.batch_duration_ms, "
        "p.watermark, p.state_rows, p.rows_dropped_by_watermark, s.status, s.message "
        "FROM monitoring.stream_progress p LEFT JOIN monitoring.stream_status s USING (query_name) "
        "ORDER BY p.query_name, p.batch_timestamp DESC"
    )
    series = db.rows(
        "SELECT query_name, date_trunc('minute', batch_timestamp) AS minute, sum(num_input_rows) AS rows, "
        "round(avg(batch_duration_ms)) AS avg_batch_ms, max(batch_duration_ms) AS max_batch_ms, "
        "round(avg(processed_rows_per_second)::numeric, 1) AS rows_per_second, "
        "sum(rows_dropped_by_watermark) AS dropped_late "
        "FROM monitoring.stream_progress WHERE batch_timestamp > now() - make_interval(mins => %s) "
        "GROUP BY 1, 2 ORDER BY 2",
        (minutes,),
    )
    return {"queries": queries, "series": series, "time_basis": "processing time (micro-batch start)"}


@router.get("/components")
def components() -> list[dict[str, Any]]:
    """State of every stage, each measured now: an unknown state is reported as such, never as healthy."""
    checks = {
        "Kafka": _kafka_state, "Spark streaming": _spark_state, "PostgreSQL": _postgres_state, "dbt": _dbt_state,
        "Feast online store": _feast_state, "MLflow registry": _mlflow_state,
    }  # fmt: skip
    out = []
    for name, check in checks.items():
        try:
            state = check()
        except Exception as exc:
            text = getattr(exc, "detail", None) or f"{type(exc).__name__}: {exc}"
            state = {"status": "fail", "detail": str(text).splitlines()[0][:200], "at": None}
        out.append({"component": name, **state})
    return [*out, {"component": "API", "status": "ok", "detail": "answered this request", "at": datetime.now(UTC)}]


def _age_status(at: datetime | None, warn: timedelta) -> str:
    return "unknown" if at is None else "ok" if datetime.now(UTC) - at < warn else "warn"


def _kafka_state() -> dict[str, Any]:
    topics = kafka()["topics"]
    return {"status": "ok", "detail": f"{len(topics)} topics, {sum(t['messages'] for t in topics):,} records retained",
            "at": datetime.now(UTC)}  # fmt: skip


def spark_lag(end_offsets: dict[str, list[int]], read: dict[str, dict[str, int]]) -> int:
    """Records in Kafka that a query has not read; a topic or partition it never saw counts from 0."""
    return sum(
        max(end - read.get(t, {}).get(str(p), 0), 0) for t, ends in end_offsets.items() for p, end in enumerate(ends)
    )


def _spark_state() -> dict[str, Any]:
    import json

    from nexusflow.events.schema import Topics

    failed = db.rows(
        "SELECT query_name, left(message, 160) AS message FROM monitoring.stream_status WHERE status = 'failed'"
    )
    row = db.one(
        "SELECT recorded_at, raw->'sources'->0->>'endOffset' AS read FROM monitoring.stream_progress "
        "WHERE query_name = 'silver' ORDER BY recorded_at DESC LIMIT 1"
    )
    if row is None:
        return {"status": "unknown", "detail": "the streaming job has not processed a batch yet", "at": None}
    ends = {t["topic"]: t["end_offsets"] for t in kafka()["topics"] if t["topic"] in Topics.INGEST}
    lag = spark_lag(ends, json.loads(row["read"] or "{}"))
    detail = f"{lag:,} records waiting for Silver"
    if failed:
        return {
            "status": "fail",
            "detail": f"query {failed[0]['query_name']} failed: {failed[0]['message']}",
            "at": row["recorded_at"],
            "lag": lag,
        }
    # An idle query reports nothing, so silence is a problem only while records are waiting.
    stalled = lag > 0 and datetime.now(UTC) - row["recorded_at"] > timedelta(minutes=5)
    return {
        "status": "fail" if stalled else "ok",
        "detail": detail + (", no batch for over 5 minutes" if stalled else ""),
        "at": row["recorded_at"],
        "lag": lag,
    }


def _postgres_state() -> dict[str, Any]:
    row = db.one("SELECT pg_size_pretty(pg_database_size(current_database())) AS size, now() AS at") or {}
    return {"status": "ok", "detail": f"database size {row.get('size')}", "at": row.get("at")}


def _dbt_state() -> dict[str, Any]:
    import json

    path = ROOT / "warehouse" / "dbt" / "target" / "run_results.json"
    if not path.exists():
        return {"status": "unknown", "detail": "dbt has not run yet", "at": None}
    results = json.loads(path.read_text(encoding="utf-8"))
    at = datetime.fromisoformat(results["metadata"]["generated_at"])
    bad = [r["unique_id"] for r in results["results"] if r["status"] in ("error", "fail")]
    if bad:
        return {"status": "fail", "detail": f"{len(bad)} failed, first: {bad[0]}", "at": at}
    return {
        "status": _age_status(at, timedelta(hours=3)),
        "detail": f"{len(results['results'])} models and tests passed",
        "at": at,
    }


def _feast_state() -> dict[str, Any]:
    tables = db.rows(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'feast_online' "
        "AND table_name LIKE 'nexusflow_%%'"
    )
    if not tables:
        return {"status": "unknown", "detail": "no feature view applied yet", "at": None}
    # Feast leaves created_ts empty for rows it materializes
    query = 'SELECT max(coalesce(created_ts, event_ts)) AS at FROM feast_online."{}"'
    newest = [db.one(query.format(t["table_name"])) for t in tables]
    at = max((r["at"] for r in newest if r and r["at"]), default=None)
    if at is not None and at.tzinfo is None:
        at = at.replace(tzinfo=UTC)
    return {"status": _age_status(at, timedelta(hours=3)), "at": at,
            "detail": f"{len(tables)} feature views" + ("" if at else ", nothing materialized yet")}  # fmt: skip


def _mlflow_state() -> dict[str, Any]:
    from nexusflow.monitoring.drift import models as served_models
    from nexusflow.monitoring.registry import champion_version

    ready, absent = [], []
    for name in served_models(get_settings()):
        try:
            ready.append(f"{name} v{champion_version(name).version}")
        except LookupError:
            absent.append(name)
    missing = f"no version in service: {', '.join(absent)}" if absent else ""
    detail = "; ".join(filter(None, [", ".join(ready), missing]))
    return {"status": "warn" if absent else "ok", "at": datetime.now(UTC), "detail": detail}


@router.get("/kafka")
def kafka() -> dict[str, Any]:
    from confluent_kafka import TopicPartition

    from nexusflow.events.schema import Topics
    from nexusflow.kafka.clients import AdminClient, Consumer

    bootstrap = get_settings().kafka_bootstrap
    try:
        meta = AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": 3000}).list_topics(timeout=5)
    except Exception as exc:
        raise HTTPException(503, f"Kafka unreachable: {exc}") from exc
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "nexusflow-api-offsets"})
    topics = []
    try:
        for name in (*Topics.INGEST, Topics.DLQ, Topics.LABELS):
            if name not in meta.topics:
                continue
            parts = meta.topics[name].partitions
            marks = [c.get_watermark_offsets(TopicPartition(name, p), timeout=5) for p in parts]
            topics.append(
                {
                    "topic": name,
                    "partitions": len(parts),
                    "messages": sum(h - lo for lo, h in marks),
                    "end_offsets": [h for _, h in marks],
                }
            )
    finally:
        c.close()
    return {"topics": topics}


def _prometheus_range(query: str, minutes: int, step_s: int) -> list[dict[str, Any]]:
    import time

    s = get_settings()
    end = time.time()
    resp = httpx.get(
        f"{s.prometheus_url}/api/v1/query_range",
        params={"query": query, "start": end - minutes * 60, "end": end, "step": step_s},
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()["data"]["result"]


@router.get("/kafka/history")
def kafka_history(minutes: int = Query(60, ge=5, le=7 * 24 * 60)) -> dict[str, Any]:
    """Kafka write throughput per topic and Spark's lag behind it, from Prometheus (measured, not estimated)."""
    step = max(15, minutes * 60 // 240)  # at most ~240 points per series
    try:
        throughput = _prometheus_range("sum by (topic) (rate(nexusflow_kafka_topic_end_offset[5m]))", minutes, step)
        lag = _prometheus_range("max by (query) (nexusflow_spark_kafka_lag_records)", minutes, step)
    except (httpx.HTTPError, KeyError) as exc:
        raise HTTPException(
            503, f"Prometheus unavailable ({type(exc).__name__}); start the observability group"
        ) from exc

    def pivot(result: list[dict], label: str) -> list[dict[str, Any]]:
        points: dict[float, dict[str, Any]] = {}
        for series in result:
            name = series["metric"].get(label, "total")
            for ts, value in series["values"]:
                points.setdefault(ts, {"t": ts})[name] = round(float(value), 2)
        return [points[k] for k in sorted(points)]

    return {
        "step_s": step,
        "throughput": pivot(throughput, "topic"),
        "lag": pivot(lag, "query"),
        "topics": sorted({r["metric"].get("topic", "total") for r in throughput}),
        "queries": sorted({r["metric"].get("query", "total") for r in lag}),
        "source": "Prometheus: rate of topic end offsets over 5 min; Spark records behind the topic end",
    }


def _as_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    parsed = datetime.fromisoformat(str(value))  # Python 3.11+ accepts a trailing Z
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


@router.get("/timeline")
def timeline(hours: int = Query(24, ge=1, le=24 * 30)) -> dict[str, Any]:
    """Failures and recoveries in one list: alerts, failed and recovered flow runs, Spark restarts."""
    events: list[dict[str, Any]] = []
    if db.table_exists("monitoring.alerts"):
        for a in db.rows(
            "SELECT id, source, severity, title, created_at, acknowledged_at FROM monitoring.alerts "
            "WHERE created_at > now() - make_interval(hours => %s) ORDER BY created_at DESC LIMIT 300",
            (hours,),
        ):
            events.append(
                {
                    "at": a["created_at"], "kind": "alert", "severity": a["severity"], "component": a["source"],
                    "title": a["title"], "resolved_at": a["acknowledged_at"],
                }
            )  # fmt: skip
    if db.table_exists("monitoring.stream_progress"):
        # A new run id is a query (re)start: after a crash, a stack restart or a deployment.
        for r in db.rows(
            "WITH b AS (SELECT query_name, run_id, batch_timestamp, "
            "lag(batch_timestamp) OVER w AS prev_ts, lag(run_id) OVER w AS prev_run "
            "FROM monitoring.stream_progress WHERE batch_timestamp > now() - make_interval(hours => %s) "
            "WINDOW w AS (PARTITION BY query_name ORDER BY batch_timestamp)) "
            "SELECT date_trunc('minute', batch_timestamp) AS restarted_at, min(prev_ts) AS last_batch_before, "
            "array_agg(DISTINCT query_name ORDER BY query_name) AS queries FROM b "
            "WHERE prev_run IS NOT NULL AND run_id <> prev_run GROUP BY 1 ORDER BY 1 DESC",
            (hours,),
        ):
            gap = (r["restarted_at"] - r["last_batch_before"]).total_seconds() if r["last_batch_before"] else None
            events.append(
                {
                    "at": r["restarted_at"], "kind": "recovery", "severity": "info", "component": "spark-streaming",
                    "title": f"Spark queries restarted from checkpoints: {', '.join(r['queries'])}",
                    "detail": None if gap is None else f"first batch {gap / 60:.1f} min after the previous one",
                    "down_since": r["last_batch_before"],
                }
            )  # fmt: skip
    runs = flows(limit=200)
    last_failed: dict[str, dict] = {}
    for run in sorted((r for r in runs if r["start_time"]), key=lambda r: r["start_time"]):
        if run["state"] in ("FAILED", "CRASHED", "TIMEDOUT"):
            last_failed[run["flow"]] = run
            events.append(
                {
                    "at": run["end_time"] or run["start_time"], "kind": "failure", "severity": "critical",
                    "component": f"flow:{run['flow']}", "title": f"{run['flow']} run {run['name']} {run['state_name']}",
                }
            )  # fmt: skip
        elif run["state"] == "COMPLETED" and run["flow"] in last_failed:
            failed = last_failed.pop(run["flow"])
            events.append(
                {
                    "at": run["end_time"], "kind": "recovery", "severity": "info", "component": f"flow:{run['flow']}",
                    "title": f"{run['flow']} succeeded again after {failed['name']} {failed['state_name'].lower()}",
                }
            )  # fmt: skip
    for e in events:  # PostgreSQL gives datetimes, Prefect ISO strings: one type, so they sort together
        e["at"] = _as_datetime(e["at"])
    since = datetime.now(UTC) - timedelta(hours=hours)
    events = sorted((e for e in events if e["at"] >= since), key=lambda e: e["at"], reverse=True)
    counts = {k: sum(e["kind"] == k for e in events) for k in ("alert", "failure", "recovery")}
    return {"hours": hours, "counts": counts, "events": events}


@router.get("/flows")
def flows(limit: int = Query(25, ge=1, le=200)) -> list[dict[str, Any]]:
    """Recent Prefect flow runs (empty when the orchestration services are not running)."""
    url = f"http://127.0.0.1:{get_settings().prefect_port}/api"
    try:
        resp = httpx.post(f"{url}/flow_runs/filter", json={"limit": limit, "sort": "START_TIME_DESC"}, timeout=5)
        resp.raise_for_status()
        names = {f["id"]: f["name"] for f in httpx.post(f"{url}/flows/filter", json={}, timeout=5).json()}
    except httpx.HTTPError:
        return []
    return [
        {
            "id": r["id"],
            "flow": names.get(r["flow_id"], r["flow_id"]),
            "name": r["name"],
            "state": r["state_type"],
            "state_name": r["state_name"],
            "start_time": r["start_time"],
            "end_time": r["end_time"],
            "duration_s": r.get("total_run_time"),
            "parameters": r.get("parameters"),
            "run_count": r.get("run_count"),
        }
        for r in resp.json()
    ]
