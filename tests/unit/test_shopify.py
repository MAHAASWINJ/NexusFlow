"""Shopify connector against a local stand-in for the Admin API. It answers in the documented format; it is not
Shopify, so these tests prove NexusFlow's side of the integration only (docs/shopify.md lists what is verified)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import re
import threading
import urllib.error
import urllib.parse
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from pydantic import SecretStr

from nexusflow.config import get_settings
from nexusflow.connectors import webhooks
from nexusflow.connectors.base import ConfigurationError, SourceError, run
from nexusflow.connectors.shopify import deliveries, mapping, sync
from nexusflow.connectors.shopify.client import Client
from nexusflow.events import contracts
from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate
from tests.unit.test_connectors import MemoryProducer, MemoryState

SALT, SECRET = "salt", "app-secret-value"
SINCE, UNTIL = datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 25, tzinfo=UTC)

ORDER = {  # webhook shape
    "id": 5001, "name": "#1001", "created_at": "2026-12-20T10:00:00+01:00", "updated_at": "2026-12-20T10:05:00+01:00",
    "currency": "SEK", "total_price": "300.00", "current_total_price": "300.00", "financial_status": "paid",
    "fulfillment_status": None, "test": True, "email": "ann@example.org", "phone": "+46 1",
    "customer": {"id": 77, "first_name": "Ann", "last_name": "Berg", "email": "ann@example.org"},
    "shipping_address": {"name": "Ann Berg", "address1": "Road 1", "city": "Lund", "country_code": "SE"},
    "line_items": [{"id": 1, "product_id": 9, "variant_id": 90, "sku": "M-1", "name": "Mug", "quantity": 2,
                    "price": "150.00"}],
}  # fmt: skip


def money(amount):
    return {"shopMoney": {"amount": str(amount), "currencyCode": "SEK"}}


def order_node(i=5001, **kw):
    """The same order as ORDER, as the Admin API returns it."""
    return {
        "id": f"gid://shopify/Order/{i}", "name": "#1001", "createdAt": "2026-12-20T09:00:00Z",
        "updatedAt": "2026-12-20T09:05:00Z", "cancelledAt": None, "test": True, "displayFinancialStatus": "PAID",
        "displayFulfillmentStatus": "UNFULFILLED", "totalPriceSet": money("300.0"),
        "currentTotalPriceSet": money("300.0"), "customer": {"id": "gid://shopify/Customer/77"},
        "shippingAddress": {"countryCodeV2": "SE"},
        "lineItems": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": [
            {"id": "gid://shopify/LineItem/1", "name": "Mug", "sku": "M-1", "quantity": 2,
             "originalUnitPriceSet": money("150.0"), "product": {"id": "gid://shopify/Product/9"},
             "variant": {"id": "gid://shopify/ProductVariant/90"}}]},
        "transactions": [{"id": "gid://shopify/OrderTransaction/31", "kind": "SALE", "status": "SUCCESS",
                          "gateway": "bogus", "errorCode": None, "test": True, "createdAt": "2026-12-20T09:00:05Z",
                          "processedAt": "2026-12-20T09:00:05Z", "amountSet": money("300.0")}],
        "refunds": [{"id": "gid://shopify/Refund/41", "createdAt": "2026-12-21T09:00:00Z",
                     "processedAt": "2026-12-21T09:00:00Z", "totalRefundedSet": money("150.0")}],
        **kw,
    }  # fmt: skip


def page(nodes, following=None):
    return {"pageInfo": {"hasNextPage": bool(following), "endCursor": following}, "nodes": nodes}


class FakeShopify:
    """Handlers per operation name; ``script`` holds responses to send first: (status, body, headers)."""

    def __init__(self, handlers=None):
        self.handlers, self.script, self.calls, self.logins, self.valid = handlers or {}, [], [], 0, set()
        self.expires_in = 86399
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                self.reply(*outer.answer(self.path, body, self.headers))

            def reply(self, status, body, headers=None):
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def answer(self, path, body, headers):
        if path == "/admin/oauth/access_token":
            form = dict(urllib.parse.parse_qsl(body.decode()))
            if form != {"grant_type": "client_credentials", "client_id": "app-id", "client_secret": SECRET}:
                return 400, {"error": "invalid_client"}
            self.logins += 1
            self.valid = {f"token-{self.logins}"}
            return 200, {"access_token": f"token-{self.logins}", "scope": "read_orders", "expires_in": self.expires_in}
        assert path == "/admin/api/2026-10/graphql.json"
        if headers["X-Shopify-Access-Token"] not in self.valid:
            return 401, {"errors": "Invalid API key or access token"}
        q = json.loads(body)
        name = re.match(r"\w+ (\w+)", q["query"]).group(1)
        self.calls.append((name, q["variables"]))
        if self.script:
            return self.script.pop(0)
        cost = {"requestedQueryCost": 10, "throttleStatus": {"currentlyAvailable": 1900, "restoreRate": 100}}
        return 200, {"data": self.handlers[name](q["variables"]), "extensions": {"cost": cost}}


@pytest.fixture
def shop():
    made = []

    def make(handlers=None, secret=SECRET):
        fake = FakeShopify(handlers)
        made.append(fake)
        s = get_settings().model_copy(update={
            "shopify_store_domain": "dev-shop.myshopify.com", "shopify_client_id": "app-id",
            "shopify_client_secret": SecretStr(secret), "shopify_access_token": None,
        })  # fmt: skip
        waits = []
        return fake, Client(s, base_url=fake.url, sleep=waits.append), waits

    yield make
    for f in made:
        f.server.shutdown()


SHOP = {"shop": {"name": "Dev", "currencyCode": "SEK", "ianaTimezone": "UTC", "plan": {"partnerDevelopment": True}}}
LEVEL = {"updatedAt": "2026-12-22T00:00:00Z", "location": {"id": "gid://shopify/Location/3"},
         "quantities": [{"name": "available", "quantity": 0}]}  # fmt: skip


def catalogue():
    product = {"id": "gid://shopify/Product/9", "title": "Mug", "status": "ACTIVE", "vendor": "V", "productType": "Cup",
               "updatedAt": "2026-12-19T00:00:00Z", "variants": {"nodes": [
                   {"id": "gid://shopify/ProductVariant/90", "sku": "M-1", "title": "Blue", "price": "150.00",
                    "inventoryItem": {"id": "gid://shopify/InventoryItem/900"}}]}}  # fmt: skip
    item = {"id": "gid://shopify/InventoryItem/900", "inventoryLevels": {"nodes": [LEVEL]}}
    return {
        "Products": lambda v: {"products": page([product])},
        "Inventory": lambda v: {"inventoryItems": page([item])},
    }


# ---------------------------------------------------------------- authentication
def test_token_is_obtained_once_renewed_when_rejected_and_never_logged(shop, caplog):
    caplog.set_level(logging.DEBUG)
    fake, client, _ = shop({"Shop": lambda v: SHOP})
    client.query(sync.SHOP)
    client.query(sync.SHOP)
    assert fake.logins == 1
    fake.valid.clear()  # revoked or expired early on Shopify's side
    assert client.query(sync.SHOP) == SHOP
    assert fake.logins == 2
    assert SECRET not in caplog.text and "token-" not in caplog.text


def test_a_connection_lost_inside_an_error_answer_does_not_hide_its_status(shop, monkeypatch):
    fake, client, _ = shop({"Shop": lambda v: SHOP})
    client.query(sync.SHOP)
    fake.valid.clear()

    def cut(*_a):
        raise ConnectionResetError("reset by peer")

    monkeypatch.setattr(urllib.error.HTTPError, "read", cut, raising=False)
    assert client.query(sync.SHOP) == SHOP and fake.logins >= 2  # the 401 still renews the token


def test_a_connection_lost_while_renewing_the_token_is_retried(shop, monkeypatch):
    fake, client, _ = shop({"Shop": lambda v: SHOP})
    client.query(sync.SHOP)
    fake.valid.clear()
    post, broken = client._post, []

    def flaky(path, body, headers):
        if path.endswith("access_token") and not broken:
            broken.append(path)
            raise SourceError("cannot reach the shop: ConnectionResetError")
        return post(path, body, headers)

    monkeypatch.setattr(client, "_post", flaky)
    assert client.query(sync.SHOP) == SHOP and broken and fake.logins >= 2


def test_token_is_renewed_before_it_expires(shop):
    fake, client, _ = shop({"Shop": lambda v: SHOP})
    fake.expires_in = 200  # less than the renewal margin
    client.query(sync.SHOP)
    client.query(sync.SHOP)
    assert fake.logins == 2


def test_wrong_credentials_and_foreign_hosts_are_configuration_errors(shop):
    _, client, _ = shop(secret="wrong-secret")
    with pytest.raises(ConfigurationError, match="invalid_client") as err:
        client.query(sync.SHOP)
    assert "wrong-secret" not in str(err.value)
    for domain in ("evil.example.com", "shop.myshopify.com.evil.com", "", None):
        with pytest.raises(ConfigurationError, match="SHOPIFY_STORE_DOMAIN"):
            Client(get_settings().model_copy(update={"shopify_store_domain": domain}))
    with pytest.raises(ConfigurationError, match="SHOPIFY_CLIENT_ID"):
        Client(get_settings().model_copy(update={"shopify_store_domain": "a.myshopify.com", "shopify_client_id": None}))


def test_missing_scope_is_reported_not_retried(shop):
    fake, client, waits = shop()
    fake.script = [(200, {"errors": [{"message": "Access denied for orders field.",
                                      "extensions": {"code": "ACCESS_DENIED"}}]})]  # fmt: skip
    with pytest.raises(ConfigurationError, match="Access denied for orders"):
        client.query(sync.SHOP)
    assert waits == []


# ---------------------------------------------------------------- retries and limits
def test_outages_and_throttling_are_waited_out(shop):
    fake, client, waits = shop({"Shop": lambda v: SHOP})
    cost = {"requestedQueryCost": 500, "throttleStatus": {"currentlyAvailable": 100, "restoreRate": 100}}
    fake.script = [
        (503, {}), (429, {}, {"Retry-After": "9"}),
        (200, {"errors": [{"message": "Throttled", "extensions": {"code": "THROTTLED"}}],
               "extensions": {"cost": cost}}),
    ]  # fmt: skip
    assert client.query(sync.SHOP) == SHOP
    assert waits[0] >= 1 and waits[1] == 9 and waits[2] == 4  # (500 - 100) points at 100 per second


def test_persistent_outage_ends_in_an_error(shop):
    fake, client, waits = shop()
    fake.script = [(500, {})] * 6
    with pytest.raises(SourceError, match="HTTP 500"):
        client.query(sync.SHOP)
    assert len(waits) == 5


def test_an_expensive_page_is_made_smaller(shop):
    fake, client, _ = shop({"Orders": lambda v: {"orders": page([])}})
    fake.script = [(200, {"errors": [{"message": "too much", "extensions": {"code": "MAX_COST_EXCEEDED"}}]})]
    list(sync.pages(client, sync.ORDERS, "orders", "x", None))
    assert [v["first"] for _, v in fake.calls] == [20, 10]


# ---------------------------------------------------------------- mapping
def test_webhook_and_admin_api_describe_the_same_order_identically():
    pushed = mapping.webhook_events("orders/create", ORDER, None, SALT)
    pushed += mapping.webhook_events("order_transactions/create", {
        "id": 31, "order_id": 5001, "kind": "sale", "status": "success", "gateway": "bogus", "amount": "300.00",
        "currency": "SEK", "test": True, "processed_at": "2026-12-20T10:00:05+01:00"}, None, SALT)  # fmt: skip
    pushed += mapping.webhook_events("refunds/create", {
        "id": 41, "order_id": 5001, "processed_at": "2026-12-21T10:00:00+01:00", "transactions": [
            {"kind": "refund", "status": "success", "amount": "150.00", "currency": "SEK", "test": True}]},
        None, SALT)  # fmt: skip
    read = mapping.order_events(mapping.order_node(order_node()), SALT)
    assert {e["event_id"]: e for e in pushed} == {e["event_id"]: e for e in read}
    assert [e["event_type"] for e in read] == ["order_created", "order_item", "order_updated", "payment_completed",
                                               "refund_issued"]  # fmt: skip


def test_events_are_valid_and_carry_no_personal_data():
    product = {"id": 9, "title": "Mug", "status": "active", "updated_at": "2026-12-20T10:00:00Z", "variants": []}
    level = {"inventory_item_id": 900, "location_id": 3, "available": 0, "updated_at": "2026-12-20T10:00:00Z"}
    evs = [
        *mapping.webhook_events("orders/create", ORDER, None, SALT),
        *mapping.webhook_events("orders/cancelled", {**ORDER, "cancelled_at": "2026-12-20T11:00:00Z"}, None, SALT),
        *mapping.webhook_events("products/update", product, None, SALT),
        *mapping.webhook_events("products/delete", {"id": 9}, "2026-12-21T00:00:00Z", SALT),
        *mapping.webhook_events("inventory_levels/update", level, None, SALT),
    ]
    for ev in evs:
        ev = {**ev, "data_mode": "live"}
        assert validate(ev).ok, validate(ev).errors
        assert not list(contracts.validator(3).iter_errors(ev)), ev
    text = json.dumps(evs) + json.dumps(mapping.redact(ORDER))
    assert not [x for x in ("Ann", "Berg", "Road", "Lund", "example.org", "+46") if x in text]
    assert validate(evs[0]).valid_record["amount_usd"] is None  # no rate for SEK: not converted, not guessed


def test_redacted_payload_yields_the_same_events_when_replayed():
    kept = mapping.redact({**ORDER, "customer": {**ORDER["customer"], "name": "Ann"}})
    assert kept["name"] == "#1001" and kept["customer"]["name"] == "[removed]" and kept["customer"]["id"] == 77
    assert mapping.webhook_events("orders/create", kept, None, SALT) == mapping.webhook_events(
        "orders/create", ORDER, None, SALT
    )


@pytest.mark.parametrize(("kind", "status", "expected"), [
    ("sale", "success", "payment_completed"), ("capture", "success", "payment_completed"),
    ("sale", "failure", "payment_failed"), ("authorization", "success", None), ("void", "success", None),
    ("refund", "success", None), ("sale", "pending", None),
])  # fmt: skip
def test_only_money_that_moved_is_a_payment(kind, status, expected):
    ev = mapping.transaction({"id": 1, "order_id": 2, "kind": kind, "status": status, "amount": "5", "currency": "EUR",
                              "processed_at": "2026-12-20T10:00:00Z", "gateway": "x"})  # fmt: skip
    assert (ev and ev["event_type"]) == expected


def test_free_orders_are_accepted_from_a_shop_but_not_elsewhere():
    free = mapping.order_created({**ORDER, "total_price": "0.00"}, SALT)[0]
    assert validate(free).ok
    assert not validate({**free, "source": "retail-invoicing"}).ok


def test_restock_without_money_and_unknown_topics_are_ignored():
    assert mapping.webhook_events("refunds/create", {"id": 1, "order_id": 2, "transactions": []}, None, SALT) == []
    assert mapping.webhook_events("customers/create", {"id": 1}, None, SALT) == []


# ---------------------------------------------------------------- backfill
def orders_in_two_pages(v):
    assert "updated_at:>='2026-12-01T00:00:00Z' updated_at:<'2026-12-25T00:00:00Z'" in v["filter"]
    return {
        "orders": page([order_node(5002, transactions=[], refunds=[])])
        if v["after"] == "p2"
        else page([order_node()], "p2")
    }


def test_backfill_reads_every_page_and_is_labelled_batch(shop):
    _, client, _ = shop({"Orders": orders_in_two_pages, **catalogue()})
    state, producer = MemoryState(), MemoryProducer()
    run(sync.Backfill(client, SINCE, UNTIL, SALT), producer, state)
    assert state.status == "completed" and json.loads(state.value)["phase"] == "done"
    events = [v for t, _, v in producer.sent if t != Topics.SHOPIFY_RAW]
    raw = [v for t, _, v in producer.sent if t == Topics.SHOPIFY_RAW]
    assert len(raw) == 4 and {v["data_mode"] for v in events} == {"batch"}
    assert len({v["event_id"] for v in events}) == len(events) == 10
    assert [v["attributes"]["available"] for v in events if v["event_type"] == "inventory_updated"] == [0]
    assert all(validate(v).ok for v in events)


def test_interrupted_backfill_resumes_at_the_page_that_failed(shop):
    fake, client, _ = shop({"Orders": orders_in_two_pages, **catalogue()})
    state, producer = MemoryState(), MemoryProducer(undelivered=[0, 3])  # Kafka loses the second page
    run(sync.Backfill(client, SINCE, UNTIL, SALT), producer, state, sleep=lambda _: None, max_failures=3)
    assert [v["after"] for name, v in fake.calls if name == "Orders"] == [None, "p2", "p2"]
    assert "did not acknowledge" in state.errors[0]
    events = [v["event_id"] for t, _, v in producer.sent if t != Topics.SHOPIFY_RAW]
    assert len(events) == 13 and len(set(events)) == 10  # the repeated page has the same ids


def test_finished_window_is_not_read_again_and_a_new_one_starts_over(shop):
    fake, client, _ = shop({"Orders": lambda v: {"orders": page([])}, **catalogue()})
    done = json.dumps({"window": ["2026-12-01T00:00:00.000Z", "2026-12-25T00:00:00.000Z"], "phase": "done"})
    assert list(sync.Backfill(client, SINCE, UNTIL, SALT).read(done)) == []
    assert list(sync.Backfill(client, SINCE, datetime(2026, 12, 26, tzinfo=UTC), SALT).read(done))
    assert fake.calls[0][0] == "Orders"


def test_customers_are_asked_for_only_with_their_scope(shop):
    """A real store refuses the whole orders query otherwise."""
    _, client, _ = shop()
    assert sync.ORDERS.count("customer { id }") == 1
    assert "customer" not in sync.orders_query(client)  # the stand-in grants read_orders only
    client.scopes = "read_customers,read_orders"
    assert sync.orders_query(client) == sync.ORDERS


def test_orders_with_many_lines_are_complete(shop):
    node = order_node()
    line = node["lineItems"]["nodes"][0]
    node["lineItems"]["pageInfo"] = {"hasNextPage": True, "endCursor": "l2"}
    more = [{**line, "id": f"gid://shopify/LineItem/{i}"} for i in (2, 3)]
    _, client, _ = shop({"Lines": lambda v: {"order": {"lineItems": page(more)}}})
    assert [ln["id"] for ln in sync.full_order(client, node)["line_items"]] == [1, 2, 3]


# ---------------------------------------------------------------- subscriptions
def test_subscribe_creates_moves_and_reports_refusals(shop):
    seen = []

    def create(v):
        seen.append((v["topic"], v["sub"]["uri"]))
        refused = [{"field": None, "message": "not approved"}] if v["topic"] == "ORDERS_CREATE" else []
        return {"webhookSubscriptionCreate": {"webhookSubscription": None, "userErrors": refused}}

    new, old = "https://new.example/api/v1/ingest/shopify", "https://old.example/api/v1/ingest/shopify"
    have = [{"id": "1", "topic": "ORDERS_PAID", "uri": old}, {"id": "2", "topic": "ORDERS_UPDATED", "uri": new},
            {"id": "3", "topic": "PRODUCTS_UPDATE", "uri": "https://someone-else.example/hook"}]  # fmt: skip
    moved = []
    _, client, _ = shop({
        "Subscriptions": lambda v: {"webhookSubscriptions": page(have)},
        "Subscribe": create,
        "Resubscribe": lambda v: moved.append(v["id"]) or {"webhookSubscriptionUpdate": {"userErrors": []}},
    })  # fmt: skip
    out = sync.subscribe(client, "https://new.example/")
    assert moved == ["1"] and out["orders/create"] == "orders/create: not approved" and out["refunds/create"] == "ok"
    assert ("PRODUCTS_UPDATE", new) in seen and "ORDERS_UPDATED" not in [t for t, _ in seen]
    with pytest.raises(ConfigurationError, match="https"):
        sync.subscribe(client, "http://plain.example")


# ---------------------------------------------------------------- webhook receiver
class Ledger:
    """The ledger's behaviour in memory; tests/integration/test_shopify_ledger.py covers the SQL."""

    def __init__(self):
        self.rows, self.fail = {}, 0

    def receive(self, conn, ident, topic, payload, **kw):
        row = self.rows.setdefault(ident, {"status": "received", "payload": mapping.redact(payload), "duplicates": 0})
        if row["status"] in ("published", "ignored"):
            row["duplicates"] += 1
            return False
        return True

    def finish(self, conn, ident, status, events=0, error=None, provider="shopify"):
        self.rows[ident].update(status=status, events=events, error=error)


@pytest.fixture
def receiver(monkeypatch):
    from contextlib import nullcontext

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from nexusflow.api.routes import ingest

    s = get_settings().model_copy(update={"shopify_store_domain": "dev-shop.myshopify.com",
                                          "shopify_client_secret": SecretStr(SECRET),
                                          "woocommerce_webhook_secret": SecretStr(SECRET)})  # fmt: skip
    ledger, producer, state = Ledger(), MemoryProducer(), MemoryState()
    monkeypatch.setattr(ingest, "get_settings", lambda: s)
    monkeypatch.setattr(ingest, "_producer", lambda: producer)
    monkeypatch.setattr(ingest, "_state", lambda source: state)
    monkeypatch.setattr(ingest, "_shopify_ledger", lambda: None)
    monkeypatch.setattr(ingest, "_store", {})
    monkeypatch.setattr(ingest, "Client", lambda s: None)
    monkeypatch.setattr(ingest.sync, "is_test_store", lambda client, attempts=6: False)
    monkeypatch.setattr(ingest, "audit", lambda *a, **k: None)
    monkeypatch.setattr(ingest.db, "pool", lambda: type("P", (), {"connection": lambda self: nullcontext()})())
    monkeypatch.setattr(ingest.deliveries, "receive", ledger.receive)
    monkeypatch.setattr(ingest.deliveries, "finish", ledger.finish)
    app = FastAPI()
    app.include_router(ingest.webhook_router)
    client = TestClient(app)

    def send(topic="orders/create", payload=ORDER, ident="w-1", secret=SECRET, shop="dev-shop.myshopify.com"):
        body = json.dumps(payload).encode()
        sig = base64.b64encode(hmac.new(secret.encode(), body, hashlib.sha256).digest()).decode()
        return client.post("/api/v1/ingest/shopify", content=body, headers={
            "X-Shopify-Topic": topic, "X-Shopify-Webhook-Id": ident, "X-Shopify-Hmac-Sha256": sig,
            "X-Shopify-Shop-Domain": shop, "X-Shopify-Triggered-At": "2026-12-20T09:00:06.123456789Z"})  # fmt: skip

    send.client = client
    return send, ledger, producer, state


def test_verified_webhook_is_published_once_and_answered_with_200(receiver):
    send, ledger, producer, state = receiver
    first, again = send(), send()
    assert (first.status_code, first.json()["accepted"]) == (200, 3)
    assert (again.status_code, again.json()) == (200, {"accepted": 0, "duplicate": True})
    assert ledger.rows["w-1"]["duplicates"] == 1 and state.status == "connected"
    assert [t for t, _, _ in producer.sent] == [Topics.SHOPIFY_RAW] + [Topics.TRANSACTIONS] * 3
    assert {v["data_mode"] for _, _, v in producer.sent} == {"live"}
    assert "example.org" not in json.dumps([v for _, _, v in producer.sent])


def test_a_development_store_is_recognised(shop):
    plan = lambda dev: {"shop": {**SHOP["shop"], "plan": {"partnerDevelopment": dev}}}  # noqa: E731
    assert sync.is_test_store(shop({"Shop": lambda v: plan(True)})[1])
    assert not sync.is_test_store(shop({"Shop": lambda v: plan(False)})[1])


def test_nothing_from_a_development_store_is_revenue(receiver, monkeypatch):
    """Shopify sends test=false for an order marked as paid by hand, also in a store that cannot take money."""
    from nexusflow.api.routes import ingest

    paid = {"id": 8, "order_id": 5001, "kind": "sale", "status": "success", "amount": "300.00", "currency": "SEK",
            "gateway": "manual", "test": False, "processed_at": "2026-12-20T09:01:00Z"}  # fmt: skip
    back = {"id": 6, "order_id": 5001, "processed_at": "2026-12-20T09:02:00Z",
            "transactions": [{**paid, "kind": "refund"}]}  # fmt: skip
    order = {**ORDER, "test": False}
    full = {**order, "transactions": [paid], "refunds": [back], "cancelled_at": "2026-12-20T09:03:00Z"}
    flags = lambda events: {ev["attributes"]["test"] for ev in events}  # noqa: E731
    assert flags(mapping.order_events(full, SALT)) == {False}
    assert flags(mapping.order_events(full, SALT, test_store=True)) == {True}

    send, _, producer, _ = receiver
    monkeypatch.setattr(ingest.sync, "is_test_store", lambda client, attempts=6: True)
    for i, (topic, payload) in enumerate(
        [
            ("orders/create", order),
            ("orders/updated", order),
            ("order_transactions/create", paid),
            ("refunds/create", back),
        ]
    ):
        assert send(topic, payload, f"t-{i}").status_code == 200
    assert flags(v for t, _, v in producer.sent if t != Topics.SHOPIFY_RAW) == {True}


def test_an_order_waits_until_the_kind_of_store_is_known(receiver, monkeypatch):
    from nexusflow.api.routes import ingest

    def unreachable(client, attempts=6):
        raise SourceError("cannot reach the store")

    send, ledger, producer, _ = receiver
    monkeypatch.setattr(ingest.sync, "is_test_store", unreachable)
    assert send().status_code == 503 and producer.sent == []
    monkeypatch.setattr(ingest.sync, "is_test_store", lambda client, attempts=6: True)
    assert send().status_code == 200 and ledger.rows["w-1"]["status"] == "published"


def test_forged_or_foreign_webhooks_leave_no_trace(receiver):
    send, ledger, producer, _ = receiver
    assert send(secret="guess").status_code == 401
    assert send(shop="other.myshopify.com").status_code == 403
    assert ledger.rows == {} and producer.sent == []


def test_kafka_outage_asks_shopify_to_retry_and_the_retry_succeeds(receiver):
    send, ledger, producer, state = receiver
    producer.undelivered = [4]
    assert send().status_code == 503
    assert ledger.rows["w-1"]["status"] == "failed" and state.status == "disconnected"
    assert send().status_code == 200
    assert ledger.rows["w-1"]["status"] == "published" and state.status == "connected"


def test_uninstalling_the_app_disconnects_visibly(receiver):
    send, _, _, state = receiver
    assert send(topic="app/uninstalled", payload={"id": 1}).status_code == 200
    assert state.status == "disconnected" and "uninstalled" in state.errors[0]


def test_woocommerce_webhook_is_verified_stored_once_and_free_of_personal_data(receiver):
    from tests.unit.test_woocommerce import ORDER as WOO

    send, ledger, producer, state = receiver

    def woo(secret=SECRET, ident="d-1", body=None):
        body = body or json.dumps(WOO).encode()
        sig = base64.b64encode(hmac.new(secret.encode(), body, hashlib.sha256).digest()).decode()
        return send.client.post("/api/v1/ingest/woocommerce", content=body, headers={
            "X-WC-Webhook-Topic": "order.created", "X-WC-Webhook-Delivery-ID": ident, "X-WC-Webhook-Signature": sig,
            "X-WC-Webhook-Source": "http://127.0.0.1:18090/"})  # fmt: skip

    assert woo(secret="guess").status_code == 401 and ledger.rows == {}
    assert send.client.post("/api/v1/ingest/woocommerce", content=b"webhook_id=3").json()["ignored"]  # its test ping
    assert ledger.rows == {} and producer.sent == []
    assert woo().json()["accepted"] == 4 and woo().json() == {"accepted": 0, "duplicate": True}
    assert [t for t, _, _ in producer.sent] == [Topics.TRANSACTIONS] * 4 and state.status == "connected"
    assert all(v["attributes"]["test"] and v["data_mode"] == "live" for _, _, v in producer.sent)
    assert "ann@" not in json.dumps([ledger.rows, [v for _, _, v in producer.sent]]).lower()
    other = json.dumps({**WOO, "id": 8}).encode()
    assert woo(body=other).json()["accepted"] == 4  # another order of the same second has the same delivery id
    error = b'{"code": "rest_no_route", "message": "No route", "data": {"status": 404}}'
    assert woo(ident="d-3", body=error).status_code == 422 and not any(
        k.startswith("d-3") for k in ledger.rows
    )  # not "ignored"
    producer.undelivered = [1]
    assert woo(ident="d-2").status_code == 503 and [
        r["status"] for k, r in ledger.rows.items() if k.startswith("d-2")
    ] == ["failed"]


def test_receiver_exposes_nothing_but_the_webhook():
    from fastapi.testclient import TestClient

    from nexusflow.api.receiver import app

    client = TestClient(app)  # no lifespan: these answers need no database
    assert client.get("/healthz").status_code == 200
    for path in ("/", "/docs", "/openapi.json", "/metrics", "/health", "/api/v1/sources", "/api/v1/shopify/status"):
        assert client.get(path).status_code == 404, path
    assert client.post("/api/v1/auth/login", json={}).status_code == 404


def test_signature_uses_the_raw_body():
    body = b'{"id": 1}'
    good = base64.b64encode(hmac.new(SECRET.encode(), body, hashlib.sha256).digest()).decode()
    webhooks.verify("shopify", SECRET, {"X-Shopify-Hmac-SHA256": good}, body)
    with pytest.raises(webhooks.Rejected):
        webhooks.verify("shopify", SECRET, {"X-Shopify-Hmac-SHA256": good}, b'{"id":1}')


def test_publish_fails_loudly():
    with pytest.raises(SourceError, match="did not acknowledge 2"):
        deliveries.publish(MemoryProducer(undelivered=[2]), "w", "orders/create", ORDER, [])
