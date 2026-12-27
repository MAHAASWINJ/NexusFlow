"""Data-quality checks on the warehouse, recorded in ``monitoring.dq_results``.

Each check returns a measured value, a threshold and a status (pass / warn / fail). Orchestration
fails the pipeline on ``fail`` results; the API and dashboard read the history.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

import psycopg

from nexusflow import logs
from nexusflow.config import Settings, get_settings
from nexusflow.warehouse.roles import run_ddl

log = logging.getLogger("nexusflow.quality")

DDL = """
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.dq_results (
    id BIGSERIAL PRIMARY KEY, run_id TEXT NOT NULL, check_name TEXT NOT NULL, status TEXT NOT NULL,
    value DOUBLE PRECISION, warn_threshold DOUBLE PRECISION, fail_threshold DOUBLE PRECISION,
    details JSONB, checked_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS dq_results_checked_at ON monitoring.dq_results (checked_at);
CREATE TABLE IF NOT EXISTS monitoring.alerts (
    id BIGSERIAL PRIMARY KEY, source TEXT NOT NULL, severity TEXT NOT NULL, title TEXT NOT NULL,
    details JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), acknowledged_at TIMESTAMPTZ);
"""


@dataclass
class CheckResult:
    check_name: str
    status: str  # pass | warn | fail
    value: float | None
    warn_threshold: float | None
    fail_threshold: float | None
    details: dict


def _grade(value: float | None, warn: float, fail: float, higher_is_worse: bool = True) -> str:
    if value is None:
        return "warn"
    if higher_is_worse:
        return "fail" if value >= fail else "warn" if value >= warn else "pass"
    return "fail" if value <= fail else "warn" if value <= warn else "pass"


def raise_alert(conn: psycopg.Connection, source: str, severity: str, title: str, details: str) -> None:
    """Opens an alert. While one with the same title is open its details are refreshed instead: a lasting problem
    is one alert, not a new one at every scheduled check."""
    updated = conn.execute(
        "UPDATE monitoring.alerts SET details = %s WHERE id = (SELECT max(id) FROM monitoring.alerts "
        "WHERE source = %s AND title = %s AND acknowledged_at IS NULL)",
        (details, source, title),
    )
    if not updated.rowcount:
        conn.execute(
            "INSERT INTO monitoring.alerts (source, severity, title, details) VALUES (%s, %s, %s, %s)",
            (source, severity, title, details),
        )


MIN_GROUP = 500  # below this a handful of rejected records would look like a surge


def worst_group(groups: list[tuple[str, Any, int, int]]) -> tuple[str, Any, int, int] | None:
    """The (origin, time slot, valid, rejected) group with the highest share of rejected records."""
    big = [g for g in groups if g[2] + g[3] >= MIN_GROUP]
    return max(big, key=lambda g: g[3] / (g[2] + g[3])) if big else None


# Records of the last hour per origin and 10 minutes. A rejected record may be unparsable, so its origin is read
# from the raw text.
SURGE_GROUPS = """
SELECT mode, slot, sum(valid)::bigint, sum(rejected)::bigint FROM (
    SELECT coalesce(data_mode, 'unknown') AS mode, floor(extract(epoch FROM kafka_ts) / 600)::bigint AS slot,
           1 AS valid, 0 AS rejected
    FROM raw.events WHERE kafka_ts > now() - interval '1 hour'
    UNION ALL
    SELECT coalesce(substring(raw_value FROM '"data_mode"\\s*:\\s*"([a-z]+)"'), 'unknown'),
           floor(extract(epoch FROM kafka_ts) / 600)::bigint, 0, 1
    FROM raw.quarantine WHERE kafka_ts > now() - interval '1 hour') r
GROUP BY 1, 2
"""


def run_checks(conn: psycopg.Connection, s: Settings, window_hours: int = 24) -> list[CheckResult]:
    q = lambda sql, *a: conn.execute(sql, a).fetchone()  # noqa: E731
    results: list[CheckResult] = []

    # 1. Freshness: minutes since the newest event was loaded into the warehouse.
    (age,) = q("SELECT extract(epoch FROM now() - max(loaded_at)) / 60 FROM raw.events")
    results.append(CheckResult("warehouse_freshness_minutes", _grade(age, 90, 24 * 60), age, 90, 24 * 60, {}))

    # 2. Invalid rate: rejected / (valid + rejected) among records that arrived in the window. The last hour
    #    catches a sudden surge that a day of good data would dilute; the day catches slow degradation. The hour is
    #    judged by its worst 10 minutes per origin, or a history download would hide bad live records.
    alert = s.dq_invalid_rate_alert
    for name, hours in (("invalid_record_rate_1h", 1), ("invalid_record_rate", window_hours)):
        valid, rejected = q(
            "SELECT (SELECT count(*) FROM raw.events WHERE kafka_ts > now() - make_interval(hours => %s)), "
            "(SELECT count(*) FROM raw.quarantine WHERE kafka_ts > now() - make_interval(hours => %s))",
            hours,
            hours,
        )
        total = valid + rejected
        rate = rejected / total if total else None
        detail: dict[str, Any] = {"valid": valid, "rejected": rejected}
        if hours == 1 and (worst := worst_group(conn.execute(SURGE_GROUPS).fetchall())):
            rate = worst[3] / (worst[2] + worst[3])
            detail["worst_10_minutes"] = {"origin": worst[0], "valid": worst[2], "rejected": worst[3]}
        reasons = dict(
            conn.execute(
                "SELECT errors ->> 0, count(*) FROM raw.quarantine WHERE kafka_ts > now() - make_interval(hours => %s) "
                "GROUP BY 1 ORDER BY 2 DESC LIMIT 5",
                (hours,),
            ).fetchall()
        )
        results.append(
            CheckResult(
                name,
                _grade(rate, alert / 2, alert),
                rate,
                alert / 2,
                alert,
                {**detail, "top_reasons": reasons},
            )
        )

    # 3. Required fields missing in the warehouse (should be impossible). Since contract v3 the customer is
    #    optional: guest invoices and card transactions have none.
    (nulls,) = q(
        "SELECT count(*) FROM raw.events WHERE event_ts IS NULL OR event_type IS NULL "
        "OR (customer_id IS NULL AND schema_version < 3)"
    )
    results.append(CheckResult("required_field_nulls", "fail" if nulls else "pass", nulls, 1, 1, {}))

    # 4. Payments must carry an amount and an order.
    (bad_pay,) = q(
        "SELECT count(*) FROM raw.events WHERE event_type IN ('payment_completed', 'payment_failed') "
        "AND (amount_usd IS NULL OR amount_usd <= 0 OR order_id IS NULL)"
    )
    results.append(CheckResult("payment_integrity", "fail" if bad_pay else "pass", bad_pay, 1, 1, {}))

    # 5. Late arrivals: share of events in the window that arrived > 10 minutes after their event time.
    # Warning only: late data is kept in Silver by design. Replayed history is late by definition and not counted.
    late, n = q(
        "SELECT count(*) FILTER (WHERE is_late), count(*) FROM raw.events "
        "WHERE data_mode IS DISTINCT FROM 'batch' AND kafka_ts > now() - make_interval(hours => %s)",
        window_hours,
    )
    late_rate = late / n if n else None
    status = "warn" if late_rate is not None and late_rate >= 0.05 else "pass"
    results.append(CheckResult("late_event_rate", status, late_rate, 0.05, None, {"late": late, "events": n}))

    # 6. Volume: events loaded in the last hour vs the hourly average of the previous 7 days.
    last_hour, avg_hour = q(
        "SELECT count(*) FILTER (WHERE loaded_at > now() - interval '1 hour'), "
        "count(*) FILTER (WHERE loaded_at <= now() - interval '1 hour' "
        "AND loaded_at > now() - interval '8 days') / 168.0 FROM raw.events"
    )
    ratio = (last_hour / avg_hour) if avg_hour else None
    status = "pass" if ratio is None or ratio >= 0.2 else "warn"  # a quiet hour is a warning, not a failure
    results.append(
        CheckResult(
            "volume_vs_7d_hourly_avg",
            status,
            ratio,
            0.2,
            None,
            {"last_hour": last_hour, "avg_hour": round(float(avg_hour or 0), 1)},
        )
    )
    return results


def record(conn: psycopg.Connection, run_id: str, results: list[CheckResult]) -> None:
    with conn.transaction():
        for r in results:
            conn.execute(
                "INSERT INTO monitoring.dq_results (run_id, check_name, status, value, warn_threshold, "
                "fail_threshold, details) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (
                    run_id,
                    r.check_name,
                    r.status,
                    r.value,
                    r.warn_threshold,
                    r.fail_threshold,
                    json.dumps(r.details, default=str),
                ),
            )
            if r.status == "fail":
                title = f"Data-quality check failed: {r.check_name}"
                raise_alert(conn, "data_quality", "critical", title, json.dumps(asdict(r), default=str))


def run(run_id: str | None = None, settings: Settings | None = None) -> list[CheckResult]:
    s = settings or get_settings()
    run_id = run_id or datetime.now(UTC).strftime("dq-%Y%m%dT%H%M%S")
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        run_ddl(conn, DDL)
        results = run_checks(conn, s)
        record(conn, run_id, results)
    for r in results:
        log.info("%-28s %-4s value=%s", r.check_name, r.status, r.value)
    return results


if __name__ == "__main__":
    logs.setup()
    run()
