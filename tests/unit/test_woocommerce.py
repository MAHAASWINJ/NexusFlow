"""WooCommerce mapping, REST client and webhook endpoint against local stand-ins (docs/woocommerce.md)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlsplit

import pytest
from pydantic import SecretStr

from nexusflow.connectors import woocommerce as woo
from nexusflow.connectors.base import ConfigurationError, SourceError
from nexusflow.events.validation import validate

ORDER = {
    "id": 7, "number": "7", "status": "processing", "currency": "USD", "total": "36.00", "customer_id": 3,
    "date_created_gmt": "2026-12-20T09:00:00", "date_modified_gmt": "2026-12-20T09:00:01", "date_paid_gmt": None,
    "payment_method": "cod", "customer_note": "leave it with Ann", "customer_ip_address": "203.0.113.9",
    "billing": {"first_name": "Ann", "last_name": "Buyer", "email": "ann@example.com", "phone": "555-0100",
                "address_1": "1 Test Street", "country": "GB"},
    "shipping": {"first_name": "Ann", "country": ""}, "refunds": [],
    "line_items": [{"id": 1, "name": "Cap", "sku": "woo-cap", "product_id": 11, "quantity": 2, "price": 16},
                   {"id": 2, "name": "Gift", "sku": "", "product_id": 12, "quantity": 1, "price": 0}],
}  # fmt: skip


def kinds(events):
    return [e["event_type"] for e in events]


def last(events):
    return events[-1]["attributes"]


def test_an_order_through_its_life():
    placed = woo.order_events(ORDER, "salt", test=True)
    assert kinds(placed) == ["order_created", "order_item", "order_item", "order_updated"]
    assert all(validate(e).ok for e in placed), [validate(e).errors for e in placed]
    assert last(placed)["financial_status"] == "pending" and placed[1]["product_id"] == "woo-11"  # cash on delivery
    assert all(e["attributes"]["test"] for e in placed)

    done = {
        **ORDER,
        "status": "completed",
        "date_paid_gmt": "2026-12-21T10:00:00",
        "date_modified_gmt": "2026-12-21T10:00:00",
    }
    paid = woo.order_events(done, "salt", test=True)
    assert "payment_completed" in kinds(paid) and last(paid)["financial_status"] == "paid"
    assert [e["event_id"] for e in paid[:3]] == [e["event_id"] for e in placed[:3]]  # told again, stored once

    back = woo.order_events({**done, "refunds": [{"id": 9, "total": "-6.00"}]}, "salt", test=True)
    refund = next(e for e in back if e["event_type"] == "refund_issued")
    assert (
        refund["amount"] == 6.0
        and last(back)["total"] == 30.0
        and last(back)["financial_status"] == "partially_refunded"
    )
    assert back[-1]["event_id"] != paid[-1]["event_id"]  # the same second, another state

    assert "order_cancelled" in kinds(woo.order_events({**ORDER, "status": "cancelled"}, "salt", test=True))
    assert "payment_failed" in kinds(woo.order_events({**ORDER, "status": "failed"}, "salt", test=True))
    assert woo.order_events({**ORDER, "status": "checkout-draft"}, "salt", test=True) == []


def test_no_personal_data_leaves_the_mapping():
    text = json.dumps(woo.order_events(ORDER, "salt", test=False))
    for private in ("Ann", "Buyer", "example.com", "555-0100", "Street", "203.0.113.9"):
        assert private not in text
    assert woo.order_events({**ORDER, "customer_id": 0}, "salt", False)[0].get("customer_id") is None
    assert (
        woo.order_events(ORDER, "other", False)[0]["customer_id"]
        != woo.order_events(ORDER, "salt", False)[0]["customer_id"]
    )


def test_products_and_stock():
    p = {"id": 11, "name": "Cap", "status": "publish", "price": "16", "sku": "woo-cap", "manage_stock": True,
         "stock_quantity": 98, "date_modified_gmt": "2026-12-20T09:00:00",
         "categories": [{"name": "Accessories"}]}  # fmt: skip
    product, stock = woo.product_events(p)
    assert validate(product).ok and validate(stock).ok
    assert product["attributes"]["product_type"] == "Accessories" and stock["attributes"]["available"] == 98
    (gone,) = woo.product_events({"id": 11}, "product.deleted", "2026-12-21T00:00:00.000000Z")
    assert validate(gone).ok and gone["attributes"]["status"] == "deleted"


@pytest.mark.parametrize(
    ("url", "local"),
    [("http://127.0.0.1:18090/", True), ("http://localhost", True), ("https://shop.example.com", False), (None, False)],
)
def test_only_a_shop_on_this_machine_is_a_test_shop(url, local):
    assert woo.is_local(url) is local


class Shop(BaseHTTPRequestHandler):
    """Checks the OAuth signature the way WooCommerce does and serves 3 orders in 2 pages."""

    failures = 0

    def do_GET(self):
        url, params = urlsplit(self.path), dict(parse_qsl(urlsplit(self.path).query))
        given = params.pop("oauth_signature", "")
        host = f"http://{self.headers['Host']}{url.path}"
        if Shop.failures:
            Shop.failures -= 1
            return self.answer(500, {}, "busy")
        if params.get("oauth_consumer_key") != "ck_1" or given != woo.signature(host, params, "cs_1"):
            return self.answer(401, {})
        page = int(params.get("page", "1"))
        rows = [{"id": i} for i in ((1, 2) if page == 1 else (3,))]
        self.answer(200, {"X-WP-TotalPages": "2"}, json.dumps(rows))

    def answer(self, status, headers, body="[]"):
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *args):
        pass


@pytest.fixture
def shop(monkeypatch):
    monkeypatch.setattr(woo.time, "sleep", lambda _: None)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Shop)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


def settings(url, key="ck_1", secret="cs_1"):
    return SimpleNamespace(woocommerce_url=url, woocommerce_consumer_key=SecretStr(key),
                           woocommerce_consumer_secret=SecretStr(secret))  # fmt: skip


def test_client_signs_pages_and_retries(shop):
    Shop.failures = 2
    client = woo.Client(settings(shop))
    pages = list(client.pages("orders", {"modified_after": "2026-12-20T00:00:00", "status": "any"}))
    assert [o["id"] for page in pages for o in page] == [1, 2, 3]
    with pytest.raises(ConfigurationError, match="refused"):
        woo.Client(settings(shop, secret="wrong")).get("orders")
    with pytest.raises(SourceError, match="cannot read"):
        woo.Client(settings("http://127.0.0.1:9"), timeout=1, attempts=1).get("orders")
    with pytest.raises(ConfigurationError, match="WOOCOMMERCE_URL"):
        woo.Client(
            SimpleNamespace(woocommerce_url=None, woocommerce_consumer_key=None, woocommerce_consumer_secret=None)
        )


def test_signature_matches_the_oauth_definition():
    base = "GET&http%3A%2F%2Fshop.test%2Fwp-json%2Fwc%2Fv3%2Forders&a%3D1%252B2%26oauth_nonce%3Dn"
    want = base64.b64encode(hmac.new(b"cs_1&", base.encode(), hashlib.sha256).digest()).decode()
    assert woo.signature("http://shop.test/wp-json/wc/v3/orders", {"oauth_nonce": "n", "a": "1+2"}, "cs_1") == want


def test_sync_publishes_only_what_is_missing(monkeypatch):
    known = {e["event_id"] for e in woo.order_events(ORDER, "salt", True)[:3]}
    sent, saved = [], []

    class Conn:
        def execute(self, sql, params=None):
            if sql.startswith("INSERT INTO monitoring.reconciliations"):
                saved.append(params)
            return SimpleNamespace(fetchall=lambda: [(i,) for i in params[0] if i in known])

    client = SimpleNamespace(url="http://127.0.0.1:1", pages=lambda path, _: [[ORDER]] if path == "orders" else [])
    producer = SimpleNamespace(send=lambda topic, key, value: sent.append(value), flush=lambda _: 0)
    from datetime import UTC, datetime

    out = woo.sync(client, Conn(), producer, datetime(2026, 12, 19, tzinfo=UTC), "salt")
    assert out["events_expected"] == 4 and out["events_missing_and_published"] == 1 and len(saved) == 1
    assert kinds(sent) == ["order_updated"] and sent[0]["data_mode"] == "batch"
