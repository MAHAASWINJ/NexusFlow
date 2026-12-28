"""Webhook sources: Stripe and a generic signed endpoint. Signatures also for Shopify and WooCommerce, whose
payloads are mapped in ``nexusflow.connectors.shopify`` and ``nexusflow.connectors.woocommerce``.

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
from nexusflow.events.validation import format_timestamp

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


def to_events(provider: str, headers: Mapping[str, str], payload: Any) -> list[dict[str, Any]]:
    if provider == "generic":  # already v3 events: one, or a list
        items = payload if isinstance(payload, list) else [payload]
        if not all(isinstance(i, dict) for i in items):
            raise Rejected("expected an event object or a list of them")
        return [{**i, "source": f"webhook:{str(i.get('source') or 'generic')[:40]}"} for i in items]
    if not isinstance(payload, dict):
        raise Rejected("expected a JSON object")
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
