"""Webhook ingestion and source status."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
import time
from functools import lru_cache
from typing import Any

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Request
from psycopg_pool import PoolTimeout
from starlette.concurrency import run_in_threadpool

from nexusflow.api import db
from nexusflow.api.security import audit, require
from nexusflow.config import get_settings
from nexusflow.connectors import webhooks, woocommerce
from nexusflow.connectors.base import Batch, ConfigurationError, SourceError, State
from nexusflow.connectors.shopify import SOURCE as SHOPIFY
from nexusflow.connectors.shopify import deliveries, mapping, sync
from nexusflow.connectors.shopify.client import Client
from nexusflow.events.schema import topic_for
from nexusflow.events.validation import parse_timestamp
from nexusflow.kafka.producer import EventProducer
from nexusflow.warehouse.roles import run_ddl

log = logging.getLogger("nexusflow.api.ingest")
router = APIRouter(prefix="/api/v1", tags=["ingest"])
webhook_router = APIRouter(prefix="/api/v1", tags=["ingest"])  # the part the public receiver serves
MAX_BODY = 2_000_000
_produce_lock = threading.Lock()  # one flush at a time, so its result belongs to this request
_store_lock = threading.Lock()
_store: dict[str, Any] = {}
STORE_CHECK_S = 3600
PROVIDERS = ("shopify", "woocommerce", "stripe", "generic")


@lru_cache
def _producer() -> EventProducer:
    cfg = {"delivery.timeout.ms": 10_000}  # answer the sender in time to retry
    return EventProducer(get_settings().kafka_bootstrap, client_id="nexusflow-webhooks", extra_config=cfg)


@lru_cache
def _state(source: str) -> State:
    return State(get_settings().warehouse_dsn, source, "live")


@lru_cache
def _shopify_ledger() -> None:
    with db.pool().connection() as conn:
        run_ddl(conn, deliveries.DDL)


def _shopify_test_store() -> bool:
    """Asked of Shopify once an hour at most, because a webhook does not say what kind of store sent it."""
    with _store_lock:
        if not _store or time.monotonic() - _store["at"] >= STORE_CHECK_S:
            try:
                test = sync.is_test_store(Client(get_settings()), attempts=1)
            except ConfigurationError as exc:  # only a webhook secret is set, or the app lost its access
                log.warning(
                    "cannot ask Shopify whether this is a development store (%s): its own test flags count", exc
                )
                test = False
            _store.update(at=time.monotonic(), test=test)
        return bool(_store["test"])


def _secrets(provider: str) -> list[str]:
    """Shopify signs an app's webhooks with its client secret, and ones made in the store admin with another."""
    s = get_settings()
    names = [f"{provider}_webhook_secret"]
    if provider == "shopify":
        names.insert(0, "shopify_client_secret")
    found = [v.get_secret_value() for n in names if (v := getattr(s, n)) and v.get_secret_value()]
    if not found:
        raise HTTPException(404, f"the {provider} webhook is not enabled (set {names[0].upper()})")
    return found


@webhook_router.post("/ingest/{provider}")
async def receive(provider: str, request: Request) -> dict[str, Any]:
    """Accepts a signed webhook. Answers 200 only after Kafka acknowledged the events, because senders repeat
    anything else (Shopify counts every status but 200 as a failure)."""
    if provider not in PROVIDERS:
        raise HTTPException(404, "unknown webhook provider")
    secrets = _secrets(provider)
    body = b""
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise HTTPException(413, "payload too large")
    if provider == "woocommerce" and re.fullmatch(rb"webhook_id=\d+", body):
        return {"accepted": 0, "ignored": True}  # the unsigned test it sends when a webhook is created; not stored
    return await run_in_threadpool(_accept, provider, secrets, request, body)


def _verify(provider: str, secrets: list[str], request: Request, body: bytes) -> None:
    for i, secret in enumerate(secrets):
        try:
            return webhooks.verify(provider, secret, request.headers, body)
        except webhooks.Rejected as exc:
            if i == len(secrets) - 1:
                audit(None, "webhook_rejected", request, 401, {"provider": provider, "reason": str(exc)})
                raise HTTPException(401, str(exc)) from exc


def _accept(provider: str, secrets: list[str], request: Request, body: bytes) -> dict[str, Any]:
    _verify(provider, secrets, request, body)
    try:
        payload = webhooks.parse(body)
        if provider == "shopify":
            return _accept_shopify(request, payload)
        if provider == "woocommerce":
            return _accept_woocommerce(request, payload)
        events = webhooks.to_events(provider, request.headers, payload)
    except webhooks.Rejected as exc:
        raise HTTPException(400, str(exc)) from exc
    if not events:
        return {"accepted": 0, "ignored": True}
    with _produce_lock:
        for ev in events:
            key = str(ev.get("customer_id") or ev.get("order_id") or ev.get("event_id"))
            _producer().send(topic_for(str(ev.get("event_type"))), key, {**ev, "data_mode": "live"})
        if _producer().flush(10):
            raise HTTPException(503, "Kafka did not acknowledge the events; please retry")
    _state(f"webhook:{provider}").committed(Batch([], received=len(events)), len(events))
    return {"accepted": len(events), "ignored": False}


def _accept_shopify(request: Request, payload: Any) -> dict[str, Any]:
    h, s = request.headers, get_settings()
    topic, ident = h.get("x-shopify-topic", ""), h.get("x-shopify-webhook-id", "")
    if not (topic and ident) or not isinstance(payload, dict):
        raise HTTPException(400, "missing X-Shopify-Topic or X-Shopify-Webhook-Id, or the body is not an object")
    shop = h.get("x-shopify-shop-domain", "").lower()
    if s.shopify_store_domain and shop != s.shopify_store_domain.strip().lower():
        audit(None, "webhook_rejected", request, 403, {"provider": "shopify", "reason": "another shop"})
        raise HTTPException(403, "this webhook is from a store that is not connected")
    triggered = h.get("x-shopify-triggered-at")
    if triggered and parse_timestamp(triggered) is None:
        triggered = None
    try:
        _shopify_ledger()
        state = _state(SHOPIFY)
        with db.pool().connection() as conn:
            fresh = deliveries.receive(
                conn, ident, topic, payload, shop_event=h.get("x-shopify-event-id"),
                version=h.get("x-shopify-api-version"), triggered_at=triggered,
            )  # fmt: skip
            if not fresh:
                return {"accepted": 0, "duplicate": True}
            try:
                test = topic.startswith(mapping.MONEY_TOPICS) and _shopify_test_store()
            except SourceError as exc:  # better late than booked as revenue: Shopify sends it again
                deliveries.finish(conn, ident, "failed", error=str(exc))
                raise HTTPException(503, "not stored yet; please retry") from exc
            events = mapping.webhook_events(topic, payload, triggered, s.pseudonym_salt(), test)
            try:
                with _produce_lock:
                    # Shopify waits 5 seconds in total, so give up early enough to answer.
                    deliveries.publish(_producer(), ident, topic, payload, events)
            except SourceError as exc:
                deliveries.finish(conn, ident, "failed", error=str(exc))
                state.failed(str(exc), len(events))
                raise HTTPException(503, "not stored yet; please retry") from exc
            deliveries.finish(conn, ident, "published" if events else "ignored", len(events))
        if topic == "app/uninstalled":
            state.failed("the app was uninstalled from the store: no further webhooks will arrive")
            return {"accepted": 0, "ignored": False}
        state.committed(Batch([], received=1, last_event_at=parse_timestamp(triggered)), len(events))
    except (psycopg.OperationalError, PoolTimeout) as exc:
        raise HTTPException(503, "not stored yet; please retry") from exc
    return {"accepted": len(events), "ignored": not events}


def _accept_woocommerce(request: Request, payload: Any) -> dict[str, Any]:
    h, s, provider = request.headers, get_settings(), woocommerce.SOURCE
    topic, ident = h.get("x-wc-webhook-topic", ""), h.get("x-wc-webhook-delivery-id", "")
    if not (topic and ident) or not isinstance(payload, dict):
        raise HTTPException(400, "missing X-WC-Webhook-Topic or X-WC-Webhook-Delivery-ID, or the body is not an object")
    if topic.split(".")[0] in ("order", "product") and not payload.get("id"):
        # The shop could not describe the record and sent its own error instead.
        audit(None, "webhook_rejected", request, 422, {"provider": provider, "reason": str(payload.get("code"))[:80]})
        raise HTTPException(422, f"no {topic} record in the body: {str(payload.get('code'))[:80]}")
    # Its delivery id is made of the webhook and the second, so two records changed together share one.
    ident += ":" + hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:12]
    test = woocommerce.is_local(h.get("x-wc-webhook-source") or s.woocommerce_url)
    events = woocommerce.webhook_events(topic, payload, s.pseudonym_salt(), test)
    try:
        _shopify_ledger()
        state = _state(woocommerce.WEBHOOK_STATE)
        with db.pool().connection() as conn:
            # Only the events are kept: the payload holds the customer's name and address, and the shop has it.
            if not deliveries.receive(conn, ident, topic, {"events": events}, provider=provider):
                return {"accepted": 0, "duplicate": True}
            try:
                with _produce_lock:
                    deliveries.publish(_producer(), ident, topic, {}, events, raw=False)
            except SourceError as exc:
                deliveries.finish(conn, ident, "failed", error=str(exc), provider=provider)
                state.failed(str(exc), len(events))
                raise HTTPException(503, "not stored yet; please retry") from exc
            deliveries.finish(conn, ident, "published" if events else "ignored", len(events), provider=provider)
        last = max((ts for e in events if (ts := parse_timestamp(e.get("event_timestamp")))), default=None)
        state.committed(Batch([], received=1, last_event_at=last), len(events))
    except (psycopg.OperationalError, PoolTimeout) as exc:
        raise HTTPException(503, "not stored yet; please retry") from exc
    return {"accepted": len(events), "ignored": not events}


def configured_source() -> str:
    s = get_settings()
    return {"wikimedia": "wikimedia-eventstreams"}.get(s.data_source, s.data_source)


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
    configured = configured_source()
    current = next((r for r in rows if r["source"] == configured), None) if s.data_mode == "live" else None
    return {"mode": s.data_mode, "configured_source": configured, "current": current, "sources": rows}


def indicator(r: dict[str, Any], stale_s: float = 60) -> str:
    """LIVE only while the source is delivering: a stopped or hung connector must not look connected."""
    if r["mode"] == "synthetic":
        return "SYNTHETIC"
    if r["mode"] == "batch":
        return "BATCH"
    if r["source"] == SHOPIFY or r["source"].startswith("webhook:"):  # pushed to us: silence is normal
        return "LIVE" if r["status"] == "connected" else "DISCONNECTED"
    return "LIVE" if r["status"] == "connected" and float(r["idle_s"]) <= stale_s else "DISCONNECTED"
