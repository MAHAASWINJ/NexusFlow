"""Shopify records -> v3 events.

Webhooks carry REST-style JSON, the Admin API GraphQL nodes. ``order_node``, ``product_node`` and
``inventory_node`` bring the latter into the webhook's shape, so one mapping defines every event and both routes
derive the same event ids: an order that arrives by webhook, backfill and reconciliation is stored once.

Money is the shop currency's. Payments come from transactions, never from an order being "paid", so a payment is
counted once. No event carries a name, address, e-mail or phone number; the customer is a keyed hash.
"""

from __future__ import annotations

import copy
import hashlib
import hmac
from typing import Any

from nexusflow.connectors.base import event_id
from nexusflow.connectors.shopify import SOURCE
from nexusflow.events.schema import EventType
from nexusflow.events.validation import format_timestamp, parse_timestamp

TOPICS = {  # webhook topic -> GraphQL enum value
    "orders/create": "ORDERS_CREATE",
    "orders/updated": "ORDERS_UPDATED",
    "orders/paid": "ORDERS_PAID",
    "orders/cancelled": "ORDERS_CANCELLED",
    "order_transactions/create": "ORDER_TRANSACTIONS_CREATE",
    "refunds/create": "REFUNDS_CREATE",
    "products/create": "PRODUCTS_CREATE",
    "products/update": "PRODUCTS_UPDATE",
    "products/delete": "PRODUCTS_DELETE",
    "inventory_levels/update": "INVENTORY_LEVELS_UPDATE",
    "app/uninstalled": "APP_UNINSTALLED",
}
MONEY_TOPICS = ("orders/", "order_transactions/", "refunds/")
MAX_VARIANTS = 100

# Personal data removed from raw payloads before they are stored anywhere. Country and province codes stay.
PERSONAL = frozenset({
    "email", "contact_email", "phone", "first_name", "last_name", "name_on_card", "address1", "address2", "city", "zip",
    "company", "latitude", "longitude", "browser_ip", "client_details", "note", "note_attributes", "customer_locale",
    "order_status_url", "token", "cart_token", "checkout_token", "landing_site", "referring_site", "receipt",
    "payment_details", "default_address", "addresses", "tags", "properties", "user_agent", "message", "authorization",
    "confirmation_number", "statement_descriptor", "payment_id",
})  # fmt: skip
PEOPLE = frozenset({"customer", "shipping_address", "billing_address"})  # in these, "name" is a person's


def redact(value: Any, person: bool = False) -> Any:
    if isinstance(value, dict):
        return {
            k: "[removed]" if v not in (None, "", [], {}) and (k in PERSONAL or (person and k == "name"))
            else redact(v, person or k in PEOPLE)
            for k, v in value.items()
        }  # fmt: skip
    if isinstance(value, list):
        return [redact(v, person) for v in value]
    return copy.copy(value)


def customer_key(ident: Any, salt: str) -> str | None:
    if not ident:
        return None
    return "S" + hmac.new(salt.encode(), f"shopify:{ident}".encode(), hashlib.sha256).hexdigest()[:12]


def _utc(v: Any) -> Any:
    ts = parse_timestamp(v)
    return format_timestamp(ts) if ts else v


def _num(v: Any) -> float | None:
    try:
        return None if v is None else round(float(v), 2)
    except (TypeError, ValueError):
        return None


def _event(kind: EventType, ident: tuple, at: Any, **fields: Any) -> dict[str, Any]:
    ev = {"event_id": event_id(SOURCE, *ident), "event_type": kind.value, "event_timestamp": _utc(at),
          "source": SOURCE, "schema_version": 3, **fields}  # fmt: skip
    return {k: v for k, v in ev.items() if v is not None}


def _order_fields(o: dict[str, Any], salt: str) -> dict[str, Any]:
    ship = o.get("shipping_address") or o.get("billing_address") or {}
    return {
        "order_id": f"shopify:{o.get('id')}",
        "currency": o.get("currency"),
        "customer_id": customer_key((o.get("customer") or {}).get("id"), salt),
        "country": ship.get("country_code"),
    }


def order_status(o: dict[str, Any], salt: str) -> dict[str, Any]:
    """The order as it stands at ``updated_at``; the warehouse keeps the newest one per order."""
    attributes = {
        "name": o.get("name"),
        "financial_status": o.get("financial_status"),
        "fulfillment_status": o.get("fulfillment_status") or "unfulfilled",
        "total": _num(o.get("current_total_price") or o.get("total_price")),
        "cancelled_at": _utc(o["cancelled_at"]) if o.get("cancelled_at") else None,
        "test": bool(o.get("test")),
    }
    at = o.get("updated_at")
    ident = ("order_status", o.get("id"), _utc(at))
    return _event(EventType.ORDER_UPDATED, ident, at, attributes=attributes, **_order_fields(o, salt))


def order_created(o: dict[str, Any], salt: str) -> list[dict[str, Any]]:
    oid, common, test = o.get("id"), _order_fields(o, salt), bool(o.get("test"))
    out = [_event(EventType.ORDER_CREATED, ("order", oid), o.get("created_at"), amount=_num(o.get("total_price")),
                  attributes={"name": o.get("name"), "test": test}, **common)]  # fmt: skip
    for ln in o.get("line_items") or []:
        qty, price = ln.get("quantity"), _num(ln.get("price"))
        amount = round(price * qty, 2) if price is not None and isinstance(qty, int) else None
        attributes = {"description": ln.get("name"), "sku": ln.get("sku") or None,
                      "variant_id": ln.get("variant_id"), "test": test}  # fmt: skip
        out.append(_event(EventType.ORDER_ITEM, ("line", oid, ln.get("id")), o.get("created_at"), quantity=qty,
                          product_id=str(ln.get("product_id") or "custom-item"), amount=amount,
                          attributes=attributes, **common))  # fmt: skip
    return out


def cancelled(o: dict[str, Any], salt: str) -> dict[str, Any]:
    return _event(EventType.ORDER_CANCELLED, ("cancel", o.get("id")), o.get("cancelled_at"),
                  attributes={"test": bool(o.get("test"))}, **_order_fields(o, salt))  # fmt: skip


def transaction(t: dict[str, Any]) -> dict[str, Any] | None:
    """Money taken, or a refused attempt. Authorizations and voids move no money; refunds have their own event."""
    if t.get("kind") not in ("sale", "capture") or t.get("status") not in ("success", "failure", "error"):
        return None
    ok = t["status"] == "success"
    return _event(
        EventType.PAYMENT_COMPLETED if ok else EventType.PAYMENT_FAILED,
        # A pending transaction reported again as successful keeps its id, so the status is part of the key.
        ("transaction", t.get("id"), "success" if ok else "failure"),
        t.get("processed_at") or t.get("created_at"),
        order_id=f"shopify:{t.get('order_id')}", amount=_num(t.get("amount")), currency=t.get("currency"),
        payment_method=t.get("gateway") or "unknown",
        failure_reason=None if ok else str(t.get("error_code") or "declined").lower(),
        attributes={"test": bool(t.get("test"))},
    )  # fmt: skip


def refund(r: dict[str, Any]) -> dict[str, Any] | None:
    """None when nothing was paid back, e.g. a restock or a refund still pending."""
    paid = [t for t in r.get("transactions") or [] if t.get("kind") == "refund" and t.get("status") == "success"]
    total = round(sum(_num(t.get("amount")) or 0 for t in paid), 2)
    if not total:
        return None
    return _event(EventType.REFUND_ISSUED, ("refund", r.get("id")), r.get("processed_at") or r.get("created_at"),
                  order_id=f"shopify:{r.get('order_id')}", amount=total, currency=paid[0].get("currency"),
                  attributes={"test": any(bool(t.get("test")) for t in paid)})  # fmt: skip


def product(p: dict[str, Any], deleted_at: Any = None) -> dict[str, Any]:
    pid = p.get("id")
    if deleted_at:  # the payload of products/delete is only the id
        return _event(EventType.PRODUCT_UPDATED, ("product_deleted", pid), deleted_at, product_id=str(pid),
                      attributes={"title": None, "status": "deleted"})  # fmt: skip
    variants = [
        {"variant_id": v.get("id"), "sku": v.get("sku") or None, "title": v.get("title"), "price": _num(v.get("price")),
         "inventory_item_id": v.get("inventory_item_id")}
        for v in (p.get("variants") or [])[:MAX_VARIANTS]
    ]  # fmt: skip
    attributes = {"title": p.get("title"), "status": p.get("status"), "vendor": p.get("vendor"),
                  "product_type": p.get("product_type"), "variants": variants}  # fmt: skip
    ident = ("product", pid, _utc(p.get("updated_at")))
    return _event(EventType.PRODUCT_UPDATED, ident, p.get("updated_at"), product_id=str(pid), attributes=attributes)


def inventory(lv: dict[str, Any]) -> dict[str, Any]:
    item, loc, at = lv.get("inventory_item_id"), lv.get("location_id"), lv.get("updated_at")
    return _event(EventType.INVENTORY_UPDATED, ("inventory", item, loc, _utc(at)), at,
                  attributes={"inventory_item_id": item, "location_id": loc,
                              "available": lv.get("available")})  # fmt: skip


def as_test(record: dict[str, Any]) -> dict[str, Any]:
    """An order, transaction or refund of a development store. Shopify flags only what went through its test gateway;
    an order marked as paid by hand carries test=false there, although nobody can have paid."""
    out = {**record, "test": True}
    for part in ("transactions", "refunds"):
        if isinstance(record.get(part), list):
            out[part] = [as_test(x) for x in record[part]]
    return out


def order_events(o: dict[str, Any], salt: str, test_store: bool = False) -> list[dict[str, Any]]:
    """Everything known about an order read from the Admin API."""
    if test_store:
        o = as_test(o)
    out = [*order_created(o, salt), order_status(o, salt)]
    if o.get("cancelled_at"):
        out.append(cancelled(o, salt))
    out += [ev for t in o.get("transactions") or [] if (ev := transaction({**t, "order_id": o["id"]}))]
    out += [ev for r in o.get("refunds") or [] if (ev := refund({**r, "order_id": o["id"]}))]
    return out


def webhook_events(topic: str, payload: dict[str, Any], triggered_at: str | None, salt: str,
                   test_store: bool = False) -> list[dict[str, Any]]:  # fmt: skip
    """Empty for notifications that carry no fact the platform records (reported as ignored)."""
    if test_store and topic.startswith(MONEY_TOPICS):
        payload = as_test(payload)
    if topic == "orders/create":
        return [*order_created(payload, salt), order_status(payload, salt)]
    if topic in ("orders/updated", "orders/paid"):
        return [order_status(payload, salt)]
    if topic == "orders/cancelled":
        return [cancelled(payload, salt), order_status(payload, salt)]
    if topic == "order_transactions/create":
        return [ev] if (ev := transaction(payload)) else []
    if topic == "refunds/create":
        return [ev] if (ev := refund(payload)) else []
    if topic in ("products/create", "products/update"):
        return [product(payload)]
    if topic == "products/delete":
        return [product(payload, deleted_at=triggered_at)]
    if topic == "inventory_levels/update":
        return [inventory(payload)]
    return []


# ------------------------------------------------------------------ GraphQL nodes -> webhook shape
def _gid(g: Any) -> int | None:
    tail = str(g or "").rsplit("/", 1)[-1].split("?")[0]
    return int(tail) if tail.isdigit() else None


def _money(bag: dict[str, Any] | None) -> tuple[str | None, str | None]:
    shop = (bag or {}).get("shopMoney") or {}
    return shop.get("amount"), shop.get("currencyCode")


def _lower(v: Any) -> str | None:
    return v.lower() if isinstance(v, str) else None


def order_node(n: dict[str, Any]) -> dict[str, Any]:
    def tx(t: dict[str, Any]) -> dict[str, Any]:
        amount, currency = _money(t.get("amountSet"))
        return {"id": _gid(t["id"]), "kind": _lower(t.get("kind")), "status": _lower(t.get("status")),
                "gateway": t.get("gateway"), "amount": amount, "currency": currency, "test": t.get("test"),
                "error_code": t.get("errorCode"), "created_at": t.get("createdAt"),
                "processed_at": t.get("processedAt")}  # fmt: skip

    def back(r: dict[str, Any]) -> dict[str, Any]:
        amount, currency = _money(r.get("totalRefundedSet"))
        done = {"kind": "refund", "status": "success", "amount": amount, "currency": currency, "test": n.get("test")}
        return {"id": _gid(r["id"]), "created_at": r.get("createdAt"), "processed_at": r.get("processedAt"),
                "transactions": [done]}  # fmt: skip

    def line(ln: dict[str, Any]) -> dict[str, Any]:
        return {"id": _gid(ln["id"]), "name": ln.get("name"), "sku": ln.get("sku"), "quantity": ln.get("quantity"),
                "price": _money(ln.get("originalUnitPriceSet"))[0],
                "product_id": _gid((ln.get("product") or {}).get("id")),
                "variant_id": _gid((ln.get("variant") or {}).get("id"))}  # fmt: skip

    total, currency = _money(n.get("totalPriceSet"))
    return {
        "id": _gid(n["id"]), "name": n.get("name"), "created_at": n.get("createdAt"), "updated_at": n.get("updatedAt"),
        "cancelled_at": n.get("cancelledAt"), "test": n.get("test"), "currency": currency, "total_price": total,
        "current_total_price": _money(n.get("currentTotalPriceSet"))[0],
        "financial_status": _lower(n.get("displayFinancialStatus")),
        "fulfillment_status": _lower(n.get("displayFulfillmentStatus")),
        "customer": {"id": _gid((n.get("customer") or {}).get("id"))},
        "shipping_address": {"country_code": (n.get("shippingAddress") or {}).get("countryCodeV2")},
        "line_items": [line(x) for x in (n.get("lineItems") or {}).get("nodes") or []],
        "transactions": [tx(t) for t in n.get("transactions") or []],
        "refunds": [back(r) for r in n.get("refunds") or []],
    }  # fmt: skip


def product_node(n: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": _gid(n["id"]), "title": n.get("title"), "status": _lower(n.get("status")), "vendor": n.get("vendor"),
        "product_type": n.get("productType"), "updated_at": n.get("updatedAt"),
        "variants": [
            {"id": _gid(v["id"]), "sku": v.get("sku"), "title": v.get("title"), "price": v.get("price"),
             "inventory_item_id": _gid((v.get("inventoryItem") or {}).get("id"))}
            for v in (n.get("variants") or {}).get("nodes") or []
        ],
    }  # fmt: skip


def inventory_node(n: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {"inventory_item_id": _gid(n["id"]), "location_id": _gid((lv.get("location") or {}).get("id")),
         "updated_at": lv.get("updatedAt"),
         "available": next((q["quantity"] for q in lv.get("quantities") or [] if q.get("name") == "available"), None)}
        for lv in (n.get("inventoryLevels") or {}).get("nodes") or []
    ]  # fmt: skip
