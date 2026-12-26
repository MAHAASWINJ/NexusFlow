"""Data quality, drift, alerts, streaming and orchestration health."""

from __future__ import annotations

from typing import Any

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query

from nexusflow.api import db
from nexusflow.api.security import require
from nexusflow.config import get_settings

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
        "round(avg(batch_duration_ms)) AS avg_batch_ms, sum(rows_dropped_by_watermark) AS dropped_late "
        "FROM monitoring.stream_progress WHERE batch_timestamp > now() - make_interval(mins => %s) "
        "GROUP BY 1, 2 ORDER BY 2",
        (minutes,),
    )
    return {"queries": queries, "series": series, "time_basis": "processing time (micro-batch start)"}


@router.get("/kafka")
def kafka() -> dict[str, Any]:
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient

    from nexusflow.events.schema import Topics

    bootstrap = get_settings().kafka_bootstrap
    try:
        meta = AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": 3000}).list_topics(timeout=5)
    except Exception as exc:
        raise HTTPException(503, f"Kafka unreachable: {exc}") from exc
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "nexusflow-api-offsets"})
    topics = []
    try:
        for name in (Topics.ACTIVITY, Topics.TRANSACTIONS, Topics.DLQ, Topics.LABELS):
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
