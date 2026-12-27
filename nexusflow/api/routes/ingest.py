"""Webhook ingestion and source status."""

from __future__ import annotations

import logging
import threading
from functools import lru_cache
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from nexusflow.api import db
from nexusflow.api.security import audit, require
from nexusflow.config import get_settings
from nexusflow.connectors import webhooks
from nexusflow.connectors.base import Batch, State
from nexusflow.events.schema import topic_for
from nexusflow.kafka.producer import EventProducer

log = logging.getLogger("nexusflow.api.ingest")
router = APIRouter(prefix="/api/v1", tags=["ingest"])
MAX_BODY = 1_000_000
_produce_lock = threading.Lock()  # one flush at a time, so its result belongs to this request


@lru_cache
def _producer() -> EventProducer:
    cfg = {"delivery.timeout.ms": 10_000}  # answer the sender in time to retry
    return EventProducer(get_settings().kafka_bootstrap, client_id="nexusflow-webhooks", extra_config=cfg)


def _secret(provider: str) -> str:
    configured = getattr(get_settings(), f"{provider}_webhook_secret", None)
    if configured is None or not configured.get_secret_value():
        raise HTTPException(404, f"the {provider} webhook is not enabled (set {provider.upper()}_WEBHOOK_SECRET)")
    return str(configured.get_secret_value())


@router.post("/ingest/{provider}", status_code=202)
async def receive(provider: str, request: Request) -> dict[str, Any]:
    """Accepts a signed webhook. Answers 202 only after Kafka acknowledged the events; otherwise the sender retries."""
    if provider not in ("shopify", "woocommerce", "stripe", "generic"):
        raise HTTPException(404, "unknown webhook provider")
    secret = _secret(provider)
    body = b""
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise HTTPException(413, "payload too large")
    from starlette.concurrency import run_in_threadpool

    return await run_in_threadpool(_accept, provider, secret, request, body)


def _accept(provider: str, secret: str, request: Request, body: bytes) -> dict[str, Any]:
    try:
        webhooks.verify(provider, secret, request.headers, body)
        events = webhooks.to_events(provider, request.headers, webhooks.parse(body))
    except webhooks.Rejected as exc:
        audit(None, "webhook_rejected", request, 401, {"provider": provider, "reason": str(exc)})
        raise HTTPException(401 if "signature" in str(exc) or "Timestamp" in str(exc) else 400, str(exc)) from exc
    if not events:
        return {"accepted": 0, "ignored": True}
    with _produce_lock:
        for ev in events:
            key = str(ev.get("customer_id") or ev.get("order_id") or ev.get("event_id"))
            _producer().send(topic_for(str(ev.get("event_type"))), key, {**ev, "data_mode": "live"})
        if _producer().flush(10):
            raise HTTPException(503, "Kafka did not acknowledge the events; please retry")
    state = State(get_settings().warehouse_dsn, f"webhook:{provider}", "live")
    state.committed(Batch([], received=len(events)), len(events))
    return {"accepted": len(events), "ignored": False}


@router.get("/sources", dependencies=[Depends(require("read"))])
def sources() -> dict[str, Any]:
    """Every source's recorded state. ``indicator`` is what the dashboard shows."""
    s = get_settings()
    rows = db.rows(
        "SELECT source, mode, status, connected_since, last_success_at, last_event_at, last_error, last_error_at, "
        "received, published, filtered, failed, reconnects, updated_at, "
        "extract(epoch FROM now() - updated_at) AS idle_s FROM monitoring.source_state ORDER BY updated_at DESC"
    ) if db.table_exists("monitoring.source_state") else []  # fmt: skip
    for r in rows:
        r["indicator"] = indicator(r)
    configured = {"wikimedia": "wikimedia-eventstreams"}.get(s.data_source, s.data_source)
    current = next((r for r in rows if r["source"] == configured), None) if s.data_mode == "live" else None
    return {"mode": s.data_mode, "configured_source": configured, "current": current, "sources": rows}


def indicator(r: dict[str, Any], stale_s: float = 60) -> str:
    """LIVE only while the source is delivering: a stopped or hung connector must not look connected."""
    if r["mode"] == "synthetic":
        return "SYNTHETIC"
    if r["mode"] == "batch":
        return "BATCH"
    if r["source"].startswith("webhook:"):  # pushed to us: silence is normal
        return "LIVE" if r["status"] == "connected" else "DISCONNECTED"
    return "LIVE" if r["status"] == "connected" and float(r["idle_s"]) <= stale_s else "DISCONNECTED"
