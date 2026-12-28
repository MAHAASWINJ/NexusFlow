"""Real orders of the local WooCommerce shop, from its checkout to the dashboard's API.

    python -m nexusflow.stack up all webhooks shop
    python scripts/verify_woocommerce.py

It buys through the shop's own checkout API and acts as the shopkeeper through WP-CLI. The orders stay in the shop
and the warehouse, marked as test orders. It stops the webhook receiver once, to lose webhooks on purpose.
"""

from __future__ import annotations

import json
import time
import urllib.request
from decimal import Decimal
from typing import Any

import psycopg

from nexusflow import shop, stack
from nexusflow.api.security import issue_token
from nexusflow.config import ROOT, get_settings
from nexusflow.connectors import woocommerce as woo
from nexusflow.lake import read_table
from nexusflow.warehouse.dbt import run_dbt
from nexusflow.warehouse.load import run as load

S = get_settings()
STORE = f"{shop.URL}/wp-json/wc/store/v1/"
BUYER = {
    "first_name": "Zebulon",
    "last_name": "Quackenbush",
    "address_1": "1 Test Street",
    "city": "London",
    "postcode": "SW1A 1AA",
    "country": "GB",
    "email": "zebulon@example.com",
    "phone": "0005550100",
}
results: list[dict[str, Any]] = []


def check(name: str, ok: bool, detail: Any) -> None:
    results.append({"check": name, "ok": bool(ok), "detail": detail})
    print(f"{'ok  ' if ok else 'FAIL'} {len(results)} {name}  {json.dumps(detail, default=str)[:260]}", flush=True)


class Browser:
    """One visitor: the shop's cart token and nonce, as its checkout page uses them."""

    def __init__(self) -> None:
        self.headers = {"Content-Type": "application/json"}

    def call(self, method: str, path: str, body: Any = None) -> Any:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(STORE + path, data, self.headers, method=method)
        with urllib.request.urlopen(req, timeout=60) as r:
            self.headers |= {k: r.headers[k] for k in ("Nonce", "Cart-Token") if r.headers.get(k)}
            return json.loads(r.read())

    def buy(self, products: list[int], quantity: int = 1) -> int:
        self.call("GET", "cart")
        for p in products:
            self.call("POST", "cart/add-item", {"id": p, "quantity": quantity})
        order = {"billing_address": BUYER, "shipping_address": BUYER, "payment_method": "cod"}
        return int(self.call("POST", "checkout", order)["order_id"])


def keeper(*args: str) -> str:
    return shop.wp(S, "wc", *args, "--user=admin")


def sql(query: str, *params: Any) -> list[tuple]:
    with psycopg.connect(S.warehouse_dsn, autocommit=True) as c:
        return c.execute(query, params).fetchall()


def deliveries(order: int) -> list[tuple]:
    return sql(
        "SELECT topic, status, events, extract(epoch FROM published_at - received_at)::float, payload::text "
        "FROM monitoring.webhook_deliveries WHERE provider = 'woocommerce' AND payload::text LIKE %s",
        f'%"woocommerce:{order}"%',
    )


def in_silver(orders: list[int], enough: int, timeout: float = 150) -> list[dict[str, Any]]:
    keys, end = {f"woocommerce:{o}" for o in orders}, time.monotonic() + timeout
    while True:
        rows = read_table("silver", "events", columns=["event_id", "event_type", "order_id"]).to_pylist()
        found = [r for r in rows if r["order_id"] in keys]
        if len({r["event_id"] for r in found}) >= enough or time.monotonic() > end:
            return found
        time.sleep(5)


def mart(order: int) -> dict[str, Any]:
    with psycopg.connect(S.warehouse_dsn, row_factory=psycopg.rows.dict_row) as c:
        key = f"woocommerce:{order}"
        return c.execute("SELECT * FROM marts.mart_shopify_orders WHERE order_id = %s", (key,)).fetchone() or {}


def api(path: str) -> Any:
    token = issue_token("verify-woocommerce", "admin", 10)
    req = urllib.request.Request(f"http://127.0.0.1:{S.api_port}{path}", headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def main() -> int:
    state = woo.status(woo.Client(S))
    check("the shop answers, with its webhooks active", not state["missing_webhooks"], state)
    with urllib.request.urlopen(shop.URL, timeout=60) as r:
        page = r.read().decode("utf-8", "replace")
    check("the shop's page shows its products", "add_to_cart_button" in page, f"{len(page)} characters")
    products = [p for p in Browser().call("GET", "products?per_page=20") if p["is_in_stock"]][:2]
    ids = [p["id"] for p in products]
    stock = {i: woo.Client(S).get(f"products/{i}")[0]["stock_quantity"] for i in ids}

    began = sql("SELECT now()")[0][0]
    kept = Browser().buy(ids)
    got = deliveries(kept)
    check(
        "an order from the checkout arrives by signed webhook",
        any(d[0] == "order.created" and d[1] == "published" for d in got),
        {"order": kept, "deliveries": [d[:4] for d in got]},
    )
    text = " ".join(d[4] for d in got).lower()
    check(
        "nothing personal is stored",
        bool(got) and not any(str(v).lower() in text for k, v in BUYER.items() if k not in ("country", "city")),
        {"looked_for": sorted(set(BUYER) - {"country", "city"})},
    )

    keeper("shop_order", "update", str(kept), "--status=completed")
    keeper("shop_order_refund", "create", str(kept), "--amount=5.00", "--api_refund=false")
    dropped = Browser().buy(ids[:1])
    keeper("shop_order", "update", str(dropped), "--status=cancelled")

    shared = sql(
        "SELECT count(*) FROM monitoring.webhook_deliveries "
        "WHERE provider = 'woocommerce' AND duplicates > 0 AND received_at > %s",
        began,
    )[0][0]
    check("changes made in the same second are all kept", shared == 0, {"taken_for_repeats": shared})
    stack.stop("webhook-receiver", S)
    missed = Browser().buy(ids[:1], quantity=2)
    unseen = deliveries(missed)
    stack.start("webhook-receiver", S)
    check("with the receiver down the shop still sells, and the webhook is lost", not unseen, {"order": missed})
    out = woo.run_sync(1)
    check("the sync finds the missed order", out["events_missing_and_published"] >= 3, out)

    rows = in_silver([kept, dropped, missed], 16)
    types = sorted({r["event_type"] for r in rows})
    twice = len(rows) - len({r["event_id"] for r in rows})
    want = {"order_created", "order_item", "order_updated", "payment_completed", "refund_issued", "order_cancelled"}
    check(
        "Kafka and Spark take them to Silver", want <= set(types), {"rows": len(rows), "types": types, "repeats": twice}
    )

    load()
    built = run_dbt("build", "--select", "+path:models/marts/shopify", "feat_shopify_customer_daily")
    check("dbt builds and tests the shop models", built.success, built.counts)
    a, b, c = mart(kept), mart(dropped), mart(missed)
    total = sum(Decimal(p["prices"]["price"]) / 10 ** p["prices"]["currency_minor_unit"] for p in products)
    check(
        "payment and partial refund are right",
        (a.get("paid"), a.get("refunded"), a.get("financial_status")) == (total, 5, "partially_refunded"),
        {k: a.get(k) for k in ("order_name", "original_total", "paid", "refunded", "financial_status", "units")},
    )
    check(
        "the cancelled order is cancelled and unpaid",
        bool(b.get("cancelled_at")) and b.get("paid") == 0,
        {k: b.get(k) for k in ("order_name", "cancelled_at", "paid")},
    )
    check(
        "the missed order is complete",
        c.get("units") == 2 and c.get("source") == "woocommerce",
        {k: c.get(k) for k in ("order_name", "units", "original_total")},
    )
    one = sql(
        "SELECT count(*) FROM marts.mart_shopify_orders WHERE order_id = ANY(%s)",
        [f"woocommerce:{o}" for o in (kept, dropped, missed)],
    )
    check("every order is there once", one[0][0] == 3, {"orders": one[0][0]})
    left = {
        r[0]: r[1]
        for r in sql(
            "SELECT inventory_item_id, available FROM marts.mart_shopify_inventory WHERE inventory_item_id = ANY(%s)",
            [f"woo-{i}" for i in ids],
        )
    }
    now = {f"woo-{i}": woo.Client(S).get(f"products/{i}")[0]["stock_quantity"] for i in ids}
    check("stock equals the shop's own", left == now, {"before": stock, "shop": now, "warehouse": left})
    data = api("/api/v1/shopify/analytics")
    listed = {o["order_id"]: o["is_test"] for o in data["orders"]}
    real = [t for t in data["totals"] if t["source"] == "woocommerce" and not t["is_test"]]
    check(
        "the dashboard's API lists them as test orders, not revenue",
        all(listed.get(f"woocommerce:{o}") for o in (kept, dropped, missed)) and not real,
        data["totals"],
    )
    leaked = sql("SELECT count(*) FROM staging.stg_events WHERE source = 'woocommerce'")[0][0]
    check("they stay out of the historical retail pages", leaked == 0, {"rows": leaked})
    status = api("/api/v1/shopify/woocommerce")
    check("the dashboard shows the shop as LIVE", status["indicator"] == "LIVE", {"indicator": status["indicator"]})

    good = sum(r["ok"] for r in results)
    target = ROOT / "benchmarks" / "results" / "woocommerce.json"
    target.write_text(
        json.dumps({"passed": good, "of": len(results), "checks": results}, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    print(f"{good}/{len(results)} checks passed; {target}")
    return 0 if good == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
