"""WooCommerce: signed webhooks and the REST API of a self-hosted, open-source shop (docs/woocommerce.md).

    python -m nexusflow.connectors.woocommerce check             connection and webhooks
    python -m nexusflow.connectors.woocommerce sync --days 60    orders and products, and what webhooks missed

Orders become the same events as Shopify's, so they share its models and dashboard page. WooCommerce does **not**
repeat a webhook it could not deliver, so ``sync`` is what closes a gap; the hourly pipeline runs it too. Both
routes derive the same event ids, so an order that arrives twice is stored once.

Orders of a shop on this machine are marked as test orders: nobody can pay in it, so they are never revenue.
No event carries a name, address, e-mail or phone number; the customer is a keyed hash.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import secrets
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote, urlsplit

from nexusflow.config import Settings, get_settings
from nexusflow.connectors.base import Batch, ConfigurationError, SourceError, State, event_id
from nexusflow.events.schema import EventType
from nexusflow.events.validation import format_timestamp, parse_timestamp

SOURCE = "woocommerce"
WEBHOOK_STATE, HISTORY_STATE = "webhook:woocommerce", "woocommerce-history"
TOPICS = ("order.created", "order.updated", "product.created", "product.updated", "product.deleted")
FINANCIAL = {"completed": "paid", "processing": "paid", "refunded": "refunded", "failed": "failed", "cancelled": "voided"}  # noqa: E501  # fmt: skip


def is_local(url: str | None) -> bool:
    host = (urlsplit(url or "").hostname or "").lower()
    return host in ("localhost", "::1") or host.startswith("127.") or host.endswith((".localhost", ".local", ".test"))


# ------------------------------------------------------------------ mapping
def _utc(v: Any) -> Any:  # WooCommerce's *_gmt fields are UTC without a zone
    ts = parse_timestamp(v)
    return format_timestamp(ts) if ts else v


def _num(v: Any) -> float | None:
    try:
        return None if v in (None, "") else round(float(v), 2)
    except (TypeError, ValueError):
        return None


def _event(kind: EventType, ident: tuple, at: Any, **fields: Any) -> dict[str, Any]:
    ev = {"event_id": event_id(SOURCE, *ident), "event_type": kind.value, "event_timestamp": _utc(at),
          "source": SOURCE, "schema_version": 3, **fields}  # fmt: skip
    return {k: v for k, v in ev.items() if v is not None}


def product_key(ident: Any) -> str:
    return f"woo-{ident}"  # both shops number their products, and the models are shared


def order_events(o: dict[str, Any], salt: str, test: bool) -> list[dict[str, Any]]:
    """Everything an order says about itself. Every payload is the whole order, so a missed webhook is made good
    by the next one."""
    oid, status = o.get("id"), o.get("status")
    if not oid or status in ("auto-draft", "checkout-draft", "trash"):  # not an order yet, or removed
        return []
    created, modified = o.get("date_created_gmt"), o.get("date_modified_gmt") or o.get("date_created_gmt")
    customer = o.get("customer_id")
    key = hmac.new(salt.encode(), f"{SOURCE}:{customer}".encode(), hashlib.sha256).hexdigest()[:12]
    common = {
        "order_id": f"{SOURCE}:{oid}",
        "currency": o.get("currency"),
        "customer_id": f"S{key}" if customer else None,  # 0 is a guest
        "country": (o.get("shipping") or {}).get("country") or (o.get("billing") or {}).get("country") or None,
    }
    name, total, mark = f"#{o.get('number') or oid}", _num(o.get("total")), {"test": test}
    method = o.get("payment_method") or "unknown"
    out = [_event(EventType.ORDER_CREATED, ("order", oid), created, amount=total, attributes={"name": name, **mark},
                  **common)]  # fmt: skip
    for ln in o.get("line_items") or []:
        qty, price = ln.get("quantity"), _num(ln.get("price"))
        amount = round(price * qty, 2) if price is not None and isinstance(qty, int) else None
        attributes = {"description": ln.get("name"), "sku": ln.get("sku") or None,
                      "variant_id": ln.get("variation_id") or None, **mark}  # fmt: skip
        out.append(_event(EventType.ORDER_ITEM, ("line", oid, ln.get("id")), created, quantity=qty, amount=amount,
                          product_id=product_key(ln.get("product_id") or "custom"), attributes=attributes,
                          **common))  # fmt: skip
    if o.get("date_paid_gmt") and total:
        out.append(_event(EventType.PAYMENT_COMPLETED, ("payment", oid), o["date_paid_gmt"], amount=total,
                          payment_method=method, attributes=mark, **common))  # fmt: skip
    if status == "failed" and total:
        out.append(_event(EventType.PAYMENT_FAILED, ("payment_failed", oid), modified, amount=total,
                          payment_method=method, failure_reason="declined", attributes=mark, **common))  # fmt: skip
    refunded = 0.0
    for r in o.get("refunds") or []:
        amount = abs(_num(r.get("total")) or 0)
        refunded += amount
        if amount:
            out.append(_event(EventType.REFUND_ISSUED, ("refund", r.get("id")), modified, amount=amount,
                              attributes=mark, **common))  # fmt: skip
    cancelled = modified if status == "cancelled" else None
    if cancelled:
        out.append(_event(EventType.ORDER_CANCELLED, ("cancel", oid), cancelled, attributes=mark, **common))
    financial = FINANCIAL.get(str(status), "pending")
    if financial == "paid" and not o.get("date_paid_gmt"):
        financial = "pending"  # cash on delivery is processed before it is paid
    elif refunded and financial == "paid":
        financial = "partially_refunded"
    attributes = {"name": name, "financial_status": financial,
                  "fulfillment_status": "fulfilled" if status in ("completed", "refunded") else "unfulfilled",
                  "total": round((total or 0) - refunded, 2), "cancelled_at": _utc(cancelled) if cancelled else None,
                  **mark}  # fmt: skip
    # Two changes within one second have one timestamp, so the state is part of the key.
    ident = ("order_status", oid, _utc(modified), status, refunded)
    return [*out, _event(EventType.ORDER_UPDATED, ident, modified, attributes=attributes, **common)]


def product_events(p: dict[str, Any], topic: str = "product.updated", now: str | None = None) -> list[dict[str, Any]]:
    pid, at = p.get("id"), p.get("date_modified_gmt")
    if not pid:
        return []
    if topic == "product.deleted":  # the payload is only the id
        return [_event(EventType.PRODUCT_UPDATED, ("product_deleted", pid), now, product_id=product_key(pid),
                       attributes={"title": None, "status": "deleted"})]  # fmt: skip
    if p.get("status") in ("auto-draft", "importing"):
        return []
    item, price, stock = product_key(pid), _num(p.get("price")), p.get("stock_quantity")
    status = {"publish": "active", "trash": "deleted"}.get(str(p.get("status")), p.get("status"))
    variant = {"variant_id": pid, "sku": p.get("sku") or None, "title": None, "price": price, "inventory_item_id": item}
    attributes = {"title": p.get("name"), "status": status, "vendor": None, "variants": [variant],
                  "product_type": next((c.get("name") for c in p.get("categories") or []), None)}  # fmt: skip
    # A sale changes the stock without touching the product's modification time.
    out = [_event(EventType.PRODUCT_UPDATED, ("product", pid, _utc(at)), at, product_id=item, attributes=attributes)]
    level = {"inventory_item_id": item, "location_id": "shop",
             "available": stock if p.get("manage_stock") is True else None}  # fmt: skip
    seen = max(filter(None, (now, _utc(at))), default=None)
    return [*out, _event(EventType.INVENTORY_UPDATED, ("inventory", pid, _utc(at), stock), seen, attributes=level)]


def webhook_events(topic: str, payload: dict[str, Any], salt: str, test: bool) -> list[dict[str, Any]]:
    """Empty for notifications the platform does not use (reported as ignored)."""
    if topic in ("order.created", "order.updated"):
        return order_events(payload, salt, test)
    if topic in ("product.created", "product.updated", "product.deleted"):
        return product_events(payload, topic, format_timestamp(datetime.now(UTC)))
    return []


# ------------------------------------------------------------------ REST API
def configured(s: Settings) -> bool:
    return bool(s.woocommerce_url and s.woocommerce_consumer_key and s.woocommerce_consumer_secret)


def signature(url: str, params: dict[str, str], secret: str) -> str:
    """OAuth 1.0a (HMAC-SHA256), WooCommerce's authentication for shops without https: the secret is never sent."""
    pairs = "&".join(f"{quote(k, '')}={quote(v, '')}" for k, v in sorted(params.items()))
    base = f"GET&{quote(url, '')}&{quote(pairs, '')}"
    return base64.b64encode(hmac.new(f"{secret}&".encode(), base.encode(), hashlib.sha256).digest()).decode()


class Client:
    def __init__(self, s: Settings, timeout: float = 30, attempts: int = 4) -> None:
        if not (s.woocommerce_url and s.woocommerce_consumer_key and s.woocommerce_consumer_secret):
            raise ConfigurationError(
                "set WOOCOMMERCE_URL, WOOCOMMERCE_CONSUMER_KEY and WOOCOMMERCE_CONSUMER_SECRET (docs/woocommerce.md)"
            )
        self.url = s.woocommerce_url.rstrip("/")
        self.key, self.secret = (
            v.get_secret_value() for v in (s.woocommerce_consumer_key, s.woocommerce_consumer_secret)
        )
        self.timeout, self.attempts = timeout, attempts

    def get(self, path: str, params: dict[str, str] | None = None) -> tuple[Any, dict[str, str]]:
        url = f"{self.url}/wp-json/wc/v3/{path}"
        for attempt in range(1, self.attempts + 1):
            query, headers = dict(params or {}), {"User-Agent": "NexusFlow", "Accept": "application/json"}
            if url.startswith("https://"):
                token = base64.b64encode(f"{self.key}:{self.secret}".encode()).decode()
                headers["Authorization"] = f"Basic {token}"
            else:
                query |= {"oauth_consumer_key": self.key, "oauth_nonce": secrets.token_hex(8),
                          "oauth_signature_method": "HMAC-SHA256",
                          "oauth_timestamp": str(int(time.time()))}  # fmt: skip
                query["oauth_signature"] = signature(url, query, self.secret)
            full = url + "?" + "&".join(f"{quote(k, '')}={quote(v, '')}" for k, v in query.items())
            try:
                context = None
                if url.startswith("https://"):
                    from nexusflow.tls import client_context

                    context = client_context()
                req = urllib.request.Request(full, headers=headers)
                with urllib.request.urlopen(req, timeout=self.timeout, context=context) as r:
                    return json.loads(r.read()), {k.lower(): v for k, v in r.headers.items()}
            except urllib.error.HTTPError as exc:
                if exc.code in (401, 403):
                    raise ConfigurationError(f"the shop refused the API key (HTTP {exc.code})") from exc
                if exc.code == 404:
                    raise ConfigurationError(f"no WooCommerce REST API at {self.url} (HTTP 404)") from exc
                error, wait = f"the shop answered HTTP {exc.code}", float(exc.headers.get("Retry-After") or 0)
            except (OSError, ValueError) as exc:  # refused, timeout, or an error page instead of JSON
                error, wait = f"cannot read the shop at {self.url}: {getattr(exc, 'reason', exc)}", 0.0
            if attempt < self.attempts:
                time.sleep(min(30.0, wait or 0.5 * 2**attempt))
        raise SourceError(error)

    def pages(self, path: str, params: dict[str, str]) -> Iterator[list[dict[str, Any]]]:
        page, last = 1, 1
        while page <= last:
            rows, headers = self.get(path, {**params, "per_page": "50", "page": str(page)})
            last = int(headers.get("x-wp-totalpages") or 1)
            yield rows
            page += 1


def sync(client: Client, conn: Any, producer: Any, since: datetime, salt: str) -> dict[str, int]:
    """Publishes what the warehouse lacks of the orders changed since ``since`` and of the current catalogue.

    Intermediate states of an order that nothing delivered cannot be read back; its current one can. Events still
    on their way to the warehouse are sent again, which their ids make harmless.
    """
    from nexusflow.connectors.shopify import deliveries

    test, until = is_local(client.url), datetime.now(UTC)
    out = {"orders_checked": 0, "products_checked": 0, "events_expected": 0, "events_missing_and_published": 0}

    def publish(events: list[dict[str, Any]], ident: str) -> None:
        ids = [ev["event_id"] for ev in events]
        rows = conn.execute("SELECT event_id FROM raw.events WHERE event_id = ANY(%s::uuid[])", (ids,)).fetchall()
        known = {str(r[0]) for r in rows}
        lost = [ev for ev in events if ev["event_id"] not in known]
        if lost:
            deliveries.publish(producer, ident, "rest-api", {}, lost, mode="batch", timeout=30, raw=False)
        out["events_expected"] += len(events)
        out["events_missing_and_published"] += len(lost)

    window = {"modified_after": since.strftime("%Y-%m-%dT%H:%M:%S"), "dates_are_gmt": "true"}
    for page in client.pages("orders", {**window, "orderby": "id", "order": "asc"}):
        for o in page:
            publish(order_events(o, salt, test), f"order:{o.get('id')}")
            out["orders_checked"] += 1
    for page in client.pages("products", {"orderby": "id", "order": "asc"}):
        for p in page:
            publish(product_events(p, now=format_timestamp(until)), f"product:{p.get('id')}")
            out["products_checked"] += 1
    conn.execute(deliveries.DDL)
    conn.execute(
        "INSERT INTO monitoring.reconciliations (source, window_from, window_to, orders_checked, events_expected, "
        "events_missing) VALUES (%s, %s, %s, %s, %s, %s)",
        (SOURCE, since, until, out["orders_checked"], out["events_expected"], out["events_missing_and_published"]),
    )
    return out


def run_sync(days: float) -> dict[str, int]:
    import psycopg

    from nexusflow.kafka.producer import EventProducer
    from nexusflow.warehouse.load import ensure_schema

    s = get_settings()
    client, state = Client(s), State(s.warehouse_dsn, HISTORY_STATE, "batch")
    try:
        with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
            ensure_schema(conn)
            producer = EventProducer(s.kafka_bootstrap, client_id="nexusflow-woocommerce")
            out = sync(client, conn, producer, datetime.now(UTC) - timedelta(days=days), s.pseudonym_salt())
    except (SourceError, ConfigurationError) as exc:
        state.failed(str(exc))
        raise
    sent = out["events_missing_and_published"]
    state.committed(Batch([], received=out["orders_checked"] + out["products_checked"]), sent)
    state.finished("completed", dict(out))
    return out


def status(client: Client) -> dict[str, Any]:
    hooks, _ = client.get("webhooks", {"per_page": "100"})
    active = {h["topic"] for h in hooks if h.get("status") == "active"}
    return {"shop": client.url, "local": is_local(client.url), "webhooks": sorted(active),
            "missing_webhooks": [t for t in TOPICS if t not in active]}  # fmt: skip


def main() -> int:
    p = argparse.ArgumentParser(prog="python -m nexusflow.connectors.woocommerce")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    sub.add_parser("sync").add_argument("--days", type=float, default=60)
    args = p.parse_args()
    try:
        out = status(Client(get_settings())) if args.cmd == "check" else run_sync(args.days)
    except (ConfigurationError, SourceError) as exc:
        print(f"error: {exc}")
        return 1
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
