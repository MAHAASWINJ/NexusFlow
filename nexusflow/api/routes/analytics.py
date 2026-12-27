"""Business analytics from the dbt marts (event time, UTC days) and streaming Gold windows."""

from __future__ import annotations

import time
from datetime import UTC, date, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query

from nexusflow.api import db
from nexusflow.api.security import require

CUSTOMER_ID = r"^C\d{6}$"  # customers of the retail dataset; Shopify's are only hashes and have no page

router = APIRouter(prefix="/api/v1/analytics", tags=["analytics"], dependencies=[Depends(require("read"))])
_gold_cache: dict[str, tuple[float, Any]] = {}


def _require(table: str) -> None:
    if not db.table_exists(table):
        raise HTTPException(503, f"{table} does not exist yet; run the warehouse pipeline (dbt build)")


@router.get("/overview")
def overview() -> dict[str, Any]:
    _require("marts.mart_daily_kpis")
    days = db.rows("SELECT * FROM marts.mart_daily_kpis ORDER BY date_day DESC LIMIT 2")
    totals = db.one(
        "SELECT sum(orders_paid) AS orders, round(sum(gross_revenue_usd), 2) AS revenue_usd, "
        "round(sum(net_revenue_usd), 2) AS net_revenue_usd, count(*) AS days, min(date_day) AS first_day, "
        "max(date_day) AS last_day FROM marts.mart_daily_kpis"
    )
    customers = db.one(
        "SELECT count(*) AS customers, count(*) FILTER (WHERE paid_orders > 0) AS buyers FROM marts.dim_customers"
    )
    fraud = db.one(
        "SELECT sum(fraud_orders) AS fraud_orders, sum(labelled_orders) AS labelled, "
        "round(sum(fraud_amount_usd), 2) AS fraud_amount_usd FROM marts.mart_fraud_daily"
    )
    dq = db.one(
        "SELECT sum(valid_records) AS valid, sum(rejected_records) AS rejected FROM marts.mart_data_quality_daily"
    )
    return {
        "today": days[0] if days else None,
        "previous_day": days[1] if len(days) > 1 else None,
        "totals": totals,
        "customers": customers,
        "fraud": fraud,
        "data_quality": dq,
        "time_basis": "event time, UTC days",
    }


@router.get("/revenue")
def revenue(
    days: int = Query(30, ge=1, le=365),
    start: Annotated[date | None, Query(description="first day (inclusive); overrides days")] = None,
    end: Annotated[date | None, Query(description="last day (inclusive)")] = None,
) -> list[dict[str, Any]]:
    _require("marts.mart_daily_kpis")
    if start or end:
        return db.rows(
            "SELECT * FROM marts.mart_daily_kpis WHERE date_day BETWEEN coalesce(%s, '-infinity'::date) "
            "AND coalesce(%s, 'infinity'::date) ORDER BY date_day",
            (start, end),
        )
    return db.rows(
        "SELECT * FROM (SELECT * FROM marts.mart_daily_kpis ORDER BY date_day DESC LIMIT %s) d ORDER BY date_day",
        (days,),
    )


@router.get("/orders")
def orders(
    day: Annotated[date, Query(description="order date (UTC)")],
    status: str | None = Query(None, pattern="^(created|paid|failed|cancelled|refunded)$"),
    fraud_only: bool = False,
    limit: int = Query(200, ge=1, le=500),
) -> dict[str, Any]:
    """Drill-down from the daily charts: the orders behind one day's numbers."""
    _require("marts.fct_orders")
    where: list[str] = ["order_date = %s"]
    params: list[Any] = [day]
    if status:
        where.append("status = %s")
        params.append(status)
    if fraud_only:
        where.append("is_fraud")
    cond = " AND ".join(where)
    summary = db.one(
        f"SELECT count(*) AS orders, count(*) FILTER (WHERE paid_ts IS NOT NULL) AS paid, "
        f"round(coalesce(sum(paid_amount_usd), 0), 2) AS paid_usd, count(*) FILTER (WHERE is_fraud) AS fraud "
        f"FROM marts.fct_orders WHERE {cond}",
        tuple(params),
    ) or {"orders": 0}
    rows = db.rows(
        f"SELECT order_id, customer_id, created_ts, status, order_amount_usd, paid_amount_usd, payment_method, "
        f"failed_attempts, country, device_type, is_fraud, is_labelled FROM marts.fct_orders WHERE {cond} "
        f"ORDER BY created_ts DESC LIMIT %s",
        (*params, limit),
    )
    return {"day": day, "summary": summary, "orders": rows, "truncated": summary["orders"] > len(rows)}


@router.get("/funnel")
def funnel(days: int = Query(30, ge=1, le=365)) -> dict[str, Any]:
    _require("marts.mart_conversion_funnel")
    daily = db.rows(
        "SELECT * FROM (SELECT * FROM marts.mart_conversion_funnel ORDER BY session_date DESC "
        "LIMIT %s) d ORDER BY session_date",
        (days,),
    )
    stages = ["sessions", "viewed", "added_to_cart", "started_checkout", "ordered", "paid"]
    totals = {s: sum(int(d[s]) for d in daily) for s in stages}
    return {
        "stages": [
            {
                "stage": s,
                "sessions": totals[s],
                "rate_from_start": round(totals[s] / totals["sessions"], 4) if totals["sessions"] else None,
            }
            for s in stages
        ],
        "daily": daily,
    }


@router.get("/products")
def products(
    days: int = Query(7, ge=1, le=365),
    limit: int = Query(20, ge=1, le=200),
    sort: str = Query("views", pattern="^(views|cart_additions|units_in_paid_sessions)$"),
) -> list[dict]:
    _require("marts.mart_product_performance")
    return db.rows(
        f"SELECT product_id, sum(views) AS views, sum(unique_viewers) AS viewer_days, "
        f"sum(cart_additions) AS cart_additions, sum(units_in_paid_sessions) AS units_in_paid_sessions, "
        f"round(sum(cart_additions)::numeric / nullif(sum(views), 0), 4) AS view_to_cart_rate "
        f"FROM marts.mart_product_performance WHERE event_date > "
        f"(SELECT max(event_date) FROM marts.mart_product_performance) - %s "
        f"GROUP BY product_id ORDER BY {sort} DESC LIMIT %s",
        (days, limit),
    )


@router.get("/payments")
def payments(days: int = Query(30, ge=1, le=365)) -> dict[str, Any]:
    _require("marts.mart_payment_methods")
    where = "WHERE event_date > (SELECT max(event_date) FROM marts.mart_payment_methods) - %s"
    by_method = db.rows(
        f"SELECT payment_method, sum(attempts) AS attempts, sum(completed) AS completed, "
        f"sum(failed) AS failed, "
        f"round(sum(failed)::numeric / nullif(sum(attempts), 0), 4) AS failure_rate, "
        f"round(sum(revenue_usd), 2) AS revenue_usd FROM marts.mart_payment_methods {where} "
        f"GROUP BY payment_method ORDER BY attempts DESC",
        (days,),
    )
    by_country = db.rows(
        f"SELECT country, sum(attempts) AS attempts, "
        f"round(sum(failed)::numeric / nullif(sum(attempts), 0), 4) AS failure_rate, "
        f"round(sum(revenue_usd), 2) AS revenue_usd FROM marts.mart_payment_methods {where} "
        f"GROUP BY country ORDER BY revenue_usd DESC",
        (days,),
    )
    reasons = db.rows(
        "SELECT failure_reason, count(*) AS failures FROM marts.fct_payments WHERE NOT succeeded "
        "AND event_date > (SELECT max(event_date) FROM marts.fct_payments) - %s "
        "GROUP BY failure_reason ORDER BY failures DESC",
        (days,),
    )
    return {"by_method": by_method, "by_country": by_country, "failure_reasons": reasons}


@router.get("/customers")
def customers(limit: int = Query(25, ge=1, le=500), search: str | None = None) -> list[dict[str, Any]]:
    _require("marts.dim_customers")
    if search:
        return db.rows(
            "SELECT * FROM marts.dim_customers WHERE customer_id ILIKE %s ORDER BY customer_id LIMIT %s",
            (f"%{search}%", limit),
        )
    return db.rows("SELECT * FROM marts.dim_customers ORDER BY lifetime_spend_usd DESC LIMIT %s", (limit,))


@router.get("/customers/{customer_id}")
def customer(customer_id: str = Path(pattern=CUSTOMER_ID)) -> dict[str, Any]:
    _require("marts.dim_customers")
    profile = db.one("SELECT * FROM marts.dim_customers WHERE customer_id = %s", (customer_id,))
    if not profile:
        raise HTTPException(404, f"customer {customer_id} not found")
    activity = db.rows(
        "SELECT * FROM intermediate.int_customer_daily WHERE customer_id = %s ORDER BY activity_date", (customer_id,)
    )
    orders = db.rows(
        "SELECT order_id, created_ts, paid_ts, paid_amount_usd, status, payment_method, country, "
        "device_type, failed_attempts, is_fraud FROM marts.fct_orders WHERE customer_id = %s "
        "ORDER BY created_ts DESC NULLS LAST LIMIT 50",
        (customer_id,),
    )
    features = db.one(
        "SELECT * FROM features.feat_customer_daily WHERE customer_id = %s ORDER BY snapshot_date DESC LIMIT 1",
        (customer_id,),
    )
    return {"profile": profile, "daily_activity": activity, "orders": orders, "latest_features": features}


@router.get("/fraud")
def fraud(days: int = Query(30, ge=1, le=365)) -> dict[str, Any]:
    _require("marts.mart_fraud_daily")
    daily = db.rows(
        "SELECT * FROM (SELECT * FROM marts.mart_fraud_daily ORDER BY order_date DESC LIMIT %s) d ORDER BY order_date",
        (days,),
    )
    by_country = db.rows(
        "SELECT country, count(*) FILTER (WHERE is_labelled) AS labelled, "
        "count(*) FILTER (WHERE is_fraud) AS fraud, round(count(*) FILTER (WHERE is_fraud)::numeric "
        "/ nullif(count(*) FILTER (WHERE is_labelled), 0), 4) AS fraud_rate "
        "FROM marts.fct_orders GROUP BY country ORDER BY fraud DESC"
    )
    recent = db.rows(
        "SELECT order_id, customer_id, paid_ts, paid_amount_usd, country, device_type, payment_method, "
        "failed_attempts, label_ts FROM marts.fct_orders WHERE is_fraud ORDER BY paid_ts DESC LIMIT 25"
    )
    return {"daily": daily, "by_country": by_country, "recent_confirmed_fraud": recent}


def _iso(v: Any) -> Any:
    """Spark writes UTC instants that Arrow returns without a zone; label them explicitly."""
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=UTC)).isoformat()
    return v.isoformat() if hasattr(v, "isoformat") else v


@router.get("/edits")
def edits(hours: int = Query(48, ge=1, le=24 * 60)) -> list[dict[str, Any]]:
    """Live wiki edits per wiki."""
    _require("marts.mart_edit_activity_hourly")
    return db.rows(
        "SELECT wiki, sum(edits) AS edits, sum(bot_edits) AS bot_edits, sum(new_pages) AS new_pages, "
        "sum(confirmed_reverted) AS confirmed_reverted FROM marts.mart_edit_activity_hourly "
        "WHERE data_mode = 'live' AND hour_ts > now() - make_interval(hours => %s) GROUP BY wiki ORDER BY 2 DESC",
        (hours,),
    )


@router.get("/realtime-windows")
def realtime_windows(
    limit: int = Query(120, ge=1, le=1440), mode: Literal["live", "batch", "synthetic"] | None = None
) -> dict[str, Any]:
    """Gold 1-minute windows from Spark (event time; a window appears once the 10-minute watermark passes)."""
    cached = _gold_cache.get("metrics_1min")
    if cached and time.monotonic() - cached[0] < 15:
        rows = cached[1]
    else:
        from nexusflow.lake import read_table

        table = read_table("gold", "metrics_1min")
        rows = table.to_pylist() if table.num_rows else []
        rows.sort(key=lambda r: r["window_start"])
        _gold_cache["metrics_1min"] = (time.monotonic(), rows)
    if mode:
        rows = [r for r in rows if r.get("data_mode") == mode]
    # Copies: the cached rows must stay untouched. Partition values (window_date) arrive as strings.
    out = [{k: _iso(v) for k, v in r.items()} for r in rows[-limit:]]
    return {"windows": out, "time_basis": "event time, 1-minute windows, 10-minute watermark"}
