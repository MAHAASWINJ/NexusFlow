"""Webhook ledger ``monitoring.webhook_deliveries``: what arrived, what became of it, and how to replay it.

A delivery is stored (personal data removed) before it is published and marked ``published`` once Kafka has
acknowledged it, so nothing Shopify handed over is lost between the two. Shopify repeats a delivery with the same
``X-Shopify-Webhook-Id``; a repeat of a published one is counted and answered without publishing again.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from nexusflow.connectors.base import SourceError, event_id
from nexusflow.connectors.shopify import mapping
from nexusflow.events.schema import Topics, topic_for
from nexusflow.events.validation import format_timestamp

DDL = """
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.webhook_deliveries (
    provider TEXT NOT NULL, webhook_id TEXT NOT NULL, event_id TEXT, topic TEXT NOT NULL, api_version TEXT,
    triggered_at TIMESTAMPTZ, received_at TIMESTAMPTZ NOT NULL DEFAULT now(), last_received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status TEXT NOT NULL DEFAULT 'received' CHECK (status IN ('received', 'published', 'ignored', 'failed')),
    attempts INT NOT NULL DEFAULT 1, duplicates INT NOT NULL DEFAULT 0, replays INT NOT NULL DEFAULT 0,
    events INT NOT NULL DEFAULT 0, error TEXT, published_at TIMESTAMPTZ, payload JSONB NOT NULL,
    PRIMARY KEY (provider, webhook_id));
CREATE INDEX IF NOT EXISTS webhook_deliveries_received ON monitoring.webhook_deliveries (received_at);
CREATE TABLE IF NOT EXISTS monitoring.reconciliations (
    id BIGSERIAL PRIMARY KEY, source TEXT NOT NULL, window_from TIMESTAMPTZ NOT NULL, window_to TIMESTAMPTZ NOT NULL,
    orders_checked INT NOT NULL, events_expected INT NOT NULL, events_missing INT NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT now());
"""  # noqa: E501


def receive(conn: Any, webhook_id: str, topic: str, payload: dict[str, Any], *, provider: str = "shopify",
            shop_event: str | None = None, version: str | None = None,
            triggered_at: str | None = None) -> bool:  # fmt: skip
    """Records a delivery. False when it was already handled, i.e. this is a repeat."""
    row = conn.execute(
        "INSERT INTO monitoring.webhook_deliveries AS d "
        "(provider, webhook_id, event_id, topic, api_version, triggered_at, payload) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (provider, webhook_id) DO UPDATE SET "
        "last_received_at = now(), attempts = d.attempts + 1, "
        "duplicates = d.duplicates + (d.status IN ('published', 'ignored'))::int RETURNING status AS status",
        (provider, webhook_id, shop_event, topic, version, triggered_at, json.dumps(mapping.redact(payload))),
    ).fetchone()
    status = row["status"] if isinstance(row, dict) else row[0]
    return status not in ("published", "ignored")


def finish(conn: Any, webhook_id: str, status: str, events: int = 0, error: str | None = None,
           provider: str = "shopify") -> None:  # fmt: skip
    conn.execute(
        "UPDATE monitoring.webhook_deliveries SET status = %s, events = %s, error = %s, "
        "published_at = CASE WHEN %s = 'published' THEN now() ELSE published_at END "
        "WHERE provider = %s AND webhook_id = %s",
        (status, events, error, status, provider, webhook_id),
    )


def raw_record(webhook_id: str, topic: str, payload: dict[str, Any], mode: str) -> dict[str, Any]:
    return {"record_id": event_id("shopify", "raw", webhook_id), "topic": topic, "data_mode": mode,
            "received_at": format_timestamp(datetime.now(UTC)), "payload": mapping.redact(payload)}  # fmt: skip


def publish(producer: Any, webhook_id: str, topic: str, payload: dict[str, Any], events: list[dict[str, Any]],
            mode: str = "live", timeout: float = 3.0, raw: bool = True) -> None:  # fmt: skip
    """The raw payload to its Bronze-only topic and the events to the shared topics; raises unless acknowledged."""
    if raw:
        producer.send(Topics.SHOPIFY_RAW, webhook_id, raw_record(webhook_id, topic, payload, mode))
    for ev in events:
        key = str(ev.get("order_id") or ev.get("product_id") or ev["event_id"])  # one order's events stay ordered
        producer.send(topic_for(str(ev["event_type"])), key, {**ev, "data_mode": mode})
    left = producer.flush(timeout)
    if left:
        raise SourceError(f"Kafka did not acknowledge {left} records")


def replay(conn: Any, producer: Any, salt: str, *, since: datetime | None = None, webhook_id: str | None = None,
           unpublished_only: bool = True, test_store: bool = False) -> dict[str, int]:  # fmt: skip
    """Publishes stored deliveries again. Event ids do not change, so what already arrived is not counted twice.

    Payloads are stored without personal data, so a replayed order has the same customer key only because
    ``customer.id`` is kept; nothing else of the customer is needed.
    """
    where, params = ["provider = 'shopify'"], list[Any]()
    if webhook_id:
        where.append("webhook_id = %s")
        params.append(webhook_id)
    elif unpublished_only:
        where.append("status IN ('received', 'failed')")
    if since:
        where.append("received_at >= %s")
        params.append(since)
    rows = conn.execute(
        "SELECT webhook_id, topic, triggered_at, payload FROM monitoring.webhook_deliveries "
        f"WHERE {' AND '.join(where)} ORDER BY coalesce(triggered_at, received_at)", params,
    ).fetchall()  # fmt: skip
    out = {"selected": len(rows), "published": 0, "ignored": 0, "events": 0}
    for ident, topic, triggered, payload in rows:
        events = mapping.webhook_events(topic, payload, triggered and format_timestamp(triggered), salt, test_store)
        publish(producer, ident, topic, payload, events, timeout=30)
        finish(conn, ident, "published" if events else "ignored", len(events))
        conn.execute("UPDATE monitoring.webhook_deliveries SET replays = replays + 1 "
                     "WHERE provider = 'shopify' AND webhook_id = %s", (ident,))  # fmt: skip
        out["published" if events else "ignored"] += 1
        out["events"] += len(events)
    return out
