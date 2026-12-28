"""The connected shops (Shopify, WooCommerce): connection, webhook deliveries and analytics. No personal data."""

from __future__ import annotations

import threading
import time
from typing import Any

from fastapi import APIRouter, Depends, Query

from nexusflow.api import db
from nexusflow.api.routes.ingest import indicator
from nexusflow.api.security import require
from nexusflow.config import get_settings
from nexusflow.connectors.base import ConfigurationError, SourceError
from nexusflow.connectors.shopify import HISTORY_SOURCE, SOURCE

router = APIRouter(prefix="/api/v1/shopify", tags=["shopify"], dependencies=[Depends(require("read"))])
CHECK_EVERY_S = 60
_lock = threading.Lock()
_checked: dict[str, Any] = {}
_woo_lock = threading.Lock()
_woo_checked: dict[str, Any] = {}


def _connection() -> dict[str, Any]:
    """Asks Shopify itself, at most once a minute: silence alone cannot tell a quiet store from a broken link."""
    from nexusflow.connectors.shopify.client import Client
    from nexusflow.connectors.shopify.sync import status

    with _lock:
        if _checked and time.monotonic() - _checked["at"] < CHECK_EVERY_S:
            return dict(_checked["result"])
        client = _checked.get("client")
        try:
            client = client or Client(get_settings(), sleep=lambda _: None)
            result: dict[str, Any] = {"connected": True, "error": None, **status(client)}
        except (ConfigurationError, SourceError) as exc:
            result = {"connected": False, "error": str(exc)}
        _checked.update(at=time.monotonic(), result=result, client=client)
        return dict(result)


def _woo_connection() -> dict[str, Any]:
    """Asks the shop itself, at most once a minute."""
    from nexusflow.connectors import woocommerce

    with _woo_lock:
        if not _woo_checked or time.monotonic() - _woo_checked["at"] >= CHECK_EVERY_S:
            try:
                client = woocommerce.Client(get_settings(), timeout=8, attempts=1)
                result: dict[str, Any] = {"connected": True, "error": None, **woocommerce.status(client)}
            except (ConfigurationError, SourceError) as exc:
                result = {"connected": False, "error": str(exc)}
            _woo_checked.update(at=time.monotonic(), result=result)
        return dict(_woo_checked["result"])


@router.get("/woocommerce")
def woocommerce_status() -> dict[str, Any]:
    from nexusflow.connectors import woocommerce

    s = get_settings()
    out: dict[str, Any] = {"configured": woocommerce.configured(s), "indicator": "NOT CONFIGURED"}
    out |= {"local": woocommerce.is_local(s.woocommerce_url), "connection": None, "webhooks": None}
    if db.table_exists("monitoring.source_state"):
        out["webhooks"] = db.one(
            "SELECT status, last_success_at, last_event_at, last_error, received, published "
            "FROM monitoring.source_state WHERE source = %s", (woocommerce.WEBHOOK_STATE,)
        )  # fmt: skip
    if out["configured"]:
        out["connection"] = conn = _woo_connection()
        failing = bool(out["webhooks"]) and out["webhooks"]["status"] == "disconnected"
        out["indicator"] = "DISCONNECTED" if not conn["connected"] else (
            "DEGRADED" if conn["missing_webhooks"] or failing else "LIVE")  # fmt: skip
    return out


@router.get("/status")
def status() -> dict[str, Any]:
    s = get_settings()
    app = s.shopify_client_id and s.shopify_client_secret
    configured = bool(s.shopify_store_domain and (s.shopify_access_token or app))  # fmt: skip
    out: dict[str, Any] = {"configured": configured, "indicator": "NOT CONFIGURED"}
    out |= dict.fromkeys(("connection", "webhooks", "backfill", "deliveries", "reconciliation"))
    if db.table_exists("monitoring.source_state"):
        for r in db.rows(
            "SELECT source, mode, status, last_success_at, last_event_at, last_error, last_error_at, received, "
            "published, failed, 0 AS idle_s FROM monitoring.source_state WHERE source IN (%s, %s)",
            (SOURCE, HISTORY_SOURCE),
        ):
            out["webhooks" if r["source"] == SOURCE else "backfill"] = r
    if db.table_exists("monitoring.webhook_deliveries"):
        out["deliveries"] = db.one(
            "SELECT count(*) AS total, count(*) FILTER (WHERE status = 'published') AS published, "
            "count(*) FILTER (WHERE status = 'ignored') AS ignored, "
            "count(*) FILTER (WHERE status IN ('failed', 'received')) AS unpublished, "
            "coalesce(sum(duplicates), 0) AS duplicates, coalesce(sum(events), 0) AS events, "
            "count(*) FILTER (WHERE received_at > now() - interval '1 hour') AS last_hour, "
            "round((percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM published_at - triggered_at)) "
            "FILTER (WHERE replays = 0))::numeric, 2) AS median_delay_s FROM monitoring.webhook_deliveries "
            "WHERE provider = 'shopify' AND received_at > now() - interval '24 hours'"
        )
        out["reconciliation"] = db.one(
            "SELECT * FROM monitoring.reconciliations WHERE source = 'shopify' ORDER BY id DESC LIMIT 1"
        )
    if configured:
        out["connection"] = conn = _connection()
        if not conn["connected"]:
            out["indicator"] = "DISCONNECTED"
        elif conn["not_subscribed"] or (out["webhooks"] and indicator(out["webhooks"]) == "DISCONNECTED"):
            out["indicator"] = "DEGRADED"  # reachable, but not every change will arrive
        else:
            out["indicator"] = "LIVE"
    return out


@router.get("/deliveries")
def recent_deliveries(limit: int = Query(50, ge=1, le=500)) -> list[dict[str, Any]]:
    if not db.table_exists("monitoring.webhook_deliveries"):
        return []
    return db.rows(
        "SELECT provider, webhook_id, topic, status, attempts, duplicates, replays, events, error, triggered_at, "
        "received_at, published_at FROM monitoring.webhook_deliveries ORDER BY received_at DESC LIMIT %s",
        (limit,),
    )


@router.get("/analytics")
def analytics(days: int = Query(60, ge=1, le=3650)) -> dict[str, Any]:
    if not db.table_exists("marts.mart_shopify_orders"):
        return {"daily": [], "orders": [], "products": [], "inventory": [], "totals": []}
    return {
        "daily": db.rows(
            "SELECT * FROM marts.mart_shopify_daily WHERE date_day > current_date - %s ORDER BY date_day", (days,)
        ),
        "totals": db.rows(
            "SELECT source, currency, is_test, sum(orders) AS orders, sum(gross_revenue) AS gross_revenue, "
            "sum(refunds) AS refunds, sum(net_revenue) AS net_revenue, sum(units) AS units "
            "FROM marts.mart_shopify_daily WHERE date_day > current_date - %s GROUP BY 1, 2, 3 ORDER BY 3, 1, 2",
            (days,),
        ),
        "orders": db.rows("SELECT * FROM marts.mart_shopify_orders ORDER BY created_at DESC LIMIT 50"),
        "products": db.rows("SELECT * FROM marts.mart_shopify_products ORDER BY units_sold DESC, title LIMIT 50"),
        "inventory": db.rows("SELECT * FROM marts.mart_shopify_inventory ORDER BY available NULLS LAST LIMIT 100"),
    }  # fmt: skip
