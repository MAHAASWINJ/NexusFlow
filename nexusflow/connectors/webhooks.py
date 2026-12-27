"""Webhook sources: Shopify, WooCommerce, Stripe and a generic signed endpoint.

Each is off until its secret is configured, and a request is accepted only if its signature matches: no secret,
no ingestion. Payloads are mapped to v3 events; what the sender did not send stays absent.

``verify`` raises ``Rejected`` for a bad signature. ``to_events`` returns the events, or an empty list for
notification types the platform does not use (the caller reports them as ignored).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from nexusflow.connectors.base import event_id
from nexusflow.events.schema import EventType
from nexusflow.events.validation import format_timestamp, parse_timestamp

STRIPE_TOLERANCE_S = 300
# Stripe amounts are in the currency's smallest unit; these currencies have no smaller unit.
ZERO_DECIMAL = {"BIF", "CLP", "DJF", "GNF", "JPY", "KMF", "KRW", "MGA", "PYG", "RWF", "UGX", "VND", "VUV", "XAF", "XOF", "XPF"}  # noqa: E501  # fmt: skip


class Rejected(Exception):
    """The request is not authentic or not well formed."""


def _hmac(secret: str, body: bytes) -> bytes:
    return hmac.new(secret.encode(), body, hashlib.sha256).digest()


def verify(provider: str, secret: str, headers: Mapping[str, str], body: bytes, now: float | None = None) -> None:
    h = {k.lower(): v for k, v in headers.items()}
    if provider in ("shopify", "woocommerce"):
        sent = h.get("x-shopify-hmac-sha256" if provider == "shopify" else "x-wc-webhook-signature", "")
        ok = hmac.compare_digest(base64.b64encode(_hmac(secret, body)).decode(), sent)
    elif provider == "stripe":
        parts = [p.split("=", 1) for p in h.get("stripe-signature", "").split(",") if "=" in p]
        stamp = next((v for k, v in parts if k == "t"), "")
        if not stamp.isdigit() or abs((now or time.time()) - int(stamp)) > STRIPE_TOLERANCE_S:
            raise Rejected("missing or expired signature timestamp")
        expected = _hmac(secret, stamp.encode() + b"." + body).hex()
        ok = any(k == "v1" and hmac.compare_digest(expected, v) for k, v in parts)
    elif provider == "generic":
        # Timestamped like Stripe's, so a captured request cannot be replayed later.
        stamp = h.get("x-nexusflow-timestamp", "")
        if not stamp.isdigit() or abs((now or time.time()) - int(stamp)) > STRIPE_TOLERANCE_S:
            raise Rejected("missing or expired X-NexusFlow-Timestamp")
        expected = _hmac(secret, stamp.encode() + b"." + body).hex()
        ok = hmac.compare_digest(expected, h.get("x-nexusflow-signature", ""))
    else:
        raise Rejected(f"unknown provider {provider!r}")
    if not ok:
        raise Rejected("signature does not match")


def _event(provider: str, kind: EventType, ident: tuple, at: str | None, order: Any, **fields: Any) -> dict[str, Any]:
    ev = {
        "event_id": event_id(provider, *ident),
        "event_type": kind.value,
        "event_timestamp": at,
        "order_id": f"{provider}:{order}",
        "source": f"{provider}-webhook",
        "schema_version": 3,
        **fields,
    }
    return {k: v for k, v in ev.items() if v is not None}


def _num(v: Any) -> float | None:
    try:
        return None if v is None else round(float(v), 2)
    except (TypeError, ValueError):
        return None


def _utc(v: Any) -> str | None:
    ts = parse_timestamp(v)
    return format_timestamp(ts) if ts else v


def _shop_order(provider: str, o: dict[str, Any], *, created: Any, currency: Any, total: Any, country: Any,
                lines: list[dict[str, Any]], paid: bool, paid_at: Any,
                method: Any) -> list[dict[str, Any]]:  # fmt: skip
    oid, common = o.get("id"), {"currency": currency, "country": country or None}
    out = [_event(provider, EventType.ORDER_CREATED, ("order", oid), _utc(created), oid, amount=_num(total), **common)]
    for ln in lines:
        qty, price = ln.get("quantity"), _num(ln.get("price"))
        amount = round(price * qty, 2) if price is not None and isinstance(qty, int) else None
        code = str(ln.get("sku") or ln.get("product_id") or "")[:20] or None
        out.append(_event(provider, EventType.ORDER_ITEM, ("line", oid, ln.get("id")), _utc(created), oid, product_id=code,  # noqa: E501
                          quantity=qty, amount=amount, attributes={"description": ln.get("name")},
                          **common))  # fmt: skip
    if paid:
        out.append(_event(provider, EventType.PAYMENT_COMPLETED, ("payment", oid), _utc(paid_at or created), oid,
                          amount=_num(total), payment_method=method or "unknown", **common))  # fmt: skip
    return out


def to_events(provider: str, headers: Mapping[str, str], payload: Any) -> list[dict[str, Any]]:
    h = {k.lower(): v for k, v in headers.items()}
    if provider == "generic":  # already v3 events: one, or a list
        items = payload if isinstance(payload, list) else [payload]
        if not all(isinstance(i, dict) for i in items):
            raise Rejected("expected an event object or a list of them")
        return [{**i, "source": f"webhook:{str(i.get('source') or 'generic')[:40]}"} for i in items]
    if not isinstance(payload, dict):
        raise Rejected("expected a JSON object")
    if provider == "shopify":
        topic = h.get("x-shopify-topic", "")
        if topic in ("orders/create", "orders/paid"):
            ship = payload.get("shipping_address") or payload.get("billing_address") or {}
            gateways = payload.get("payment_gateway_names") or []
            return _shop_order(
                provider, payload, created=payload.get("created_at"), currency=payload.get("currency"),
                total=payload.get("total_price"), country=ship.get("country_code"), lines=payload.get("line_items") or [],  # noqa: E501
                paid=payload.get("financial_status") == "paid", paid_at=payload.get("processed_at"),
                method=gateways[0] if gateways else None,
            )  # fmt: skip
        if topic == "orders/cancelled":
            oid = payload.get("id")
            return [
                _event(provider, EventType.ORDER_CANCELLED, ("cancel", oid), _utc(payload.get("cancelled_at")), oid)
            ]
        if topic == "refunds/create":
            paid_back = [t for t in payload.get("transactions") or [] if t.get("kind") == "refund"]
            total = sum(_num(t.get("amount")) or 0 for t in paid_back)
            return [_event(provider, EventType.REFUND_ISSUED, ("refund", payload.get("id")), _utc(payload.get("created_at")),  # noqa: E501
                           payload.get("order_id"), amount=round(total, 2),
                           currency=paid_back[0].get("currency") if paid_back else None)]  # fmt: skip
        return []
    if provider == "woocommerce":
        if h.get("x-wc-webhook-topic", "") not in ("order.created", "order.updated"):
            return []
        # WooCommerce's *_gmt fields are UTC without a zone
        oid = payload.get("id")
        if payload.get("status") == "cancelled":
            return [
                _event(
                    provider, EventType.ORDER_CANCELLED, ("cancel", oid), _utc(payload.get("date_modified_gmt")), oid
                )
            ]
        return _shop_order(
            provider, payload, created=payload.get("date_created_gmt"), currency=payload.get("currency"),
            total=payload.get("total"), country=(payload.get("billing") or {}).get("country"),
            lines=payload.get("line_items") or [], paid=bool(payload.get("date_paid_gmt")),
            paid_at=payload.get("date_paid_gmt"), method=payload.get("payment_method"),
        )  # fmt: skip
    if provider == "stripe":
        obj = (payload.get("data") or {}).get("object") or {}
        currency = str(obj.get("currency") or "").upper() or None
        unit = 1 if currency in ZERO_DECIMAL else 100
        kind = payload.get("type")
        at = payload.get("created")
        stamp = format_timestamp(datetime.fromtimestamp(at, UTC)) if isinstance(at, int) else None
        card = (obj.get("payment_method_details") or {}).get("type") or "unknown"
        country = ((obj.get("billing_details") or {}).get("address") or {}).get("country")
        ident, charge = (payload.get("id"),), obj.get("id")
        base = {"currency": currency, "country": country}
        if kind == "charge.succeeded":
            return [_event(provider, EventType.PAYMENT_COMPLETED, ident, stamp, charge, payment_method=card,
                           amount=round((obj.get("amount") or 0) / unit, 2), **base)]  # fmt: skip
        if kind == "charge.failed":
            return [_event(provider, EventType.PAYMENT_FAILED, ident, stamp, charge, payment_method=card,
                           amount=round((obj.get("amount") or 0) / unit, 2),
                           failure_reason=obj.get("failure_code") or "unknown", **base)]  # fmt: skip
        if kind == "charge.refunded":
            return [_event(provider, EventType.REFUND_ISSUED, ident, stamp, charge,
                           amount=round((obj.get("amount_refunded") or 0) / unit, 2), **base)]  # fmt: skip
        return []
    raise Rejected(f"unknown provider {provider!r}")


def parse(body: bytes) -> Any:
    try:
        return json.loads(body)
    except ValueError as exc:
        raise Rejected(f"body is not valid JSON: {exc}") from exc
