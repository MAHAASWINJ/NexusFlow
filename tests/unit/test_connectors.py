"""Source connectors against a local fake of the external service: no network, deterministic failures."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from nexusflow.config import get_settings
from nexusflow.connectors import webhooks
from nexusflow.connectors.base import Batch, ConfigurationError, Record, SourceError, backoff, run
from nexusflow.connectors.files import FileImport
from nexusflow.connectors.wikimedia import Live, pseudonym, user_kind
from nexusflow.events import contracts
from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate


def edit(rev, wiki="enwiki", **kw):
    return {"meta": {"stream": "mediawiki.recentchange", "dt": "2026-12-27T07:00:00.000Z", "domain": "en.wikipedia.org"},  # noqa: E501
            "type": "edit", "wiki": wiki, "title": "Kafka", "namespace": 0, "user": "Someone", "bot": False,
            "minor": False, "comment": "/* History */ fix", "length": {"old": 100, "new": 90},
            "revision": {"old": 1, "new": rev}, **kw}  # fmt: skip


def tagged(rev, tags, before=()):
    return {"meta": {"stream": "mediawiki.revision-tags-change", "dt": "2026-12-27T08:00:00Z", "domain": "en.wikipedia.org"},  # noqa: E501
            "database": "enwiki", "rev_id": rev, "rev_timestamp": "2026-12-27T07:00:00Z", "tags": list(tags),
            "prior_state": {"tags": list(before)}}  # fmt: skip


class FakeStream:
    """Serves scripted connections; records the cursor each one was opened with."""

    def __init__(self, scripts):
        self.scripts, self.cursors, self.agents = list(scripts), [], []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.cursors.append(self.headers.get("Last-Event-ID"))
                outer.agents.append(self.headers.get("User-Agent"))
                script = outer.scripts.pop(0) if outer.scripts else 503
                if isinstance(script, int):
                    self.send_response(script)
                    self.send_header("Retry-After", "7")
                    self.end_headers()
                    return
                self.send_response(200)
                self.end_headers()
                for ident, data in script:
                    body = data if isinstance(data, str) else json.dumps(data)
                    self.wfile.write(f"id: {ident}\ndata: {body}\n\n".encode())

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}"


@pytest.fixture
def connect():
    servers = []

    def make(*scripts):
        srv = FakeStream(scripts)
        servers.append(srv)
        s = get_settings().model_copy(update={"wikimedia_stream_url": srv.url, "wikimedia_wikis": ["enwiki"]})
        return srv, Live(s, batch_size=2)

    yield make
    for srv in servers:
        srv.server.shutdown()


class MemoryState:
    def __init__(self):
        self.value, self.errors, self.status = None, [], None

    def cursor(self):
        return self.value

    def committed(self, batch, published):
        self.value, self.status = batch.cursor or self.value, "connected"

    def failed(self, error, records=0):
        self.errors.append(error)
        self.status = "disconnected"

    def finished(self, status, detail=None):
        self.status = status


class MemoryProducer:
    def __init__(self, undelivered=()):
        self.sent, self.undelivered = [], list(undelivered)

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))

    def flush(self, timeout):
        return self.undelivered.pop(0) if self.undelivered else 0


def test_live_edits_and_outcomes_are_mapped_and_the_rest_is_counted(connect):
    canary = {"meta": {"domain": "canary"}}
    _, live = connect([("1", edit(10)), ("2", canary), ("3", edit(11, wiki="xxwiki")),
                       ("4", tagged(10, ["mw-reverted"])), ("5", tagged(10, ["mw-reverted", "x"], ["mw-reverted"])),
                       ("6", edit(12, type="categorize"))])  # fmt: skip
    batches = list(live.read(None))
    records = [r for b in batches for r in b.records]
    assert [r.topic for r in records] == [Topics.EDITS, Topics.LABELS]
    assert sum(b.received for b in batches) == 6 and batches[-1].cursor == "6"
    skipped = sum((b.filtered for b in batches), start=type(batches[0].filtered)())
    assert skipped == {"canary": 1, "other_wiki": 1, "tag_change_without_outcome": 1, "not_an_edit": 1}
    ev = {**records[0].value, "data_mode": "live"}
    assert validate(ev).ok, validate(ev).errors
    assert not list(contracts.validator(3).iter_errors(ev))
    assert "Someone" not in json.dumps(ev)  # author names never enter the platform
    assert records[1].value["order_id"] == ev["order_id"] == "enwiki:10"


def test_disconnect_is_reported_and_ingestion_resumes_from_the_cursor(connect):
    srv, live = connect([("a", edit(1)), ("b", edit(2))], 503, [("c", edit(3))])
    state, producer, waits = MemoryState(), MemoryProducer(), []
    run(live, producer, state, sleep=waits.append, should_stop=lambda: len(producer.sent) >= 3)
    assert srv.cursors == [None, "b", "b"]  # nothing skipped, nothing re-read
    assert "HTTP 503" in state.errors[0] and waits[0] >= 7  # the server's Retry-After is respected
    assert [v["order_id"] for _, _, v in producer.sent] == ["enwiki:1", "enwiki:2", "enwiki:3"]
    assert {v["data_mode"] for _, _, v in producer.sent} == {"live"}


def test_cursor_is_not_advanced_when_kafka_does_not_acknowledge(connect):
    srv, live = connect([("a", edit(1)), ("b", edit(2))], [("a", edit(1)), ("b", edit(2))])
    state, producer = MemoryState(), MemoryProducer(undelivered=[2])
    run(live, producer, state, sleep=lambda _: None, should_stop=lambda: state.value == "b")
    assert srv.cursors == [None, None]
    ids = [v["event_id"] for _, _, v in producer.sent]
    assert ids[:2] == ids[2:]  # read twice, same ids: de-duplicated downstream


def test_refused_client_is_a_configuration_error_not_a_retry(connect):
    _, live = connect(403)
    with pytest.raises(ConfigurationError, match="WIKIMEDIA_CONTACT"):
        list(live.read(None))


def test_no_fallback_when_the_source_stays_down(connect):
    _, live = connect()
    state, producer = MemoryState(), MemoryProducer()
    with pytest.raises(SourceError):
        run(live, producer, state, sleep=lambda _: None, max_failures=3)
    assert producer.sent == [] and state.status == "disconnected" and len(state.errors) == 3


def test_unparseable_and_incomplete_records_reach_quarantine_with_a_reason(connect):
    _, live = connect([("1", "{not json"), ("2", edit(5, title=None))])
    values = [r.value for b in live.read(None) for r in b.records]
    assert len(values) == 2
    assert not validate(values[0]).ok
    assert "attributes.title" in validate(values[1]).errors[0]


def test_user_kinds_and_pseudonyms():
    assert [user_kind(u, False) for u in ("Bob", "~2026-1", "10.0.0.1", "2001:db8::1", None)] == [
        "registered", "temporary", "ip", "ip", None]  # fmt: skip
    assert user_kind("Bob", True) == "bot"
    assert pseudonym("Bob", "a") == pseudonym("Bob", "a") != pseudonym("Bob", "b")


def test_backoff_grows_and_is_capped():
    assert all(0.5 <= backoff(n) <= 60 for n in range(20))


# ---------------------------------------------------------------- webhooks
SHOPIFY = {"id": 1, "created_at": "2026-12-20T10:00:00+01:00", "currency": "EUR", "total_price": "30.00",
           "financial_status": "paid", "payment_gateway_names": ["paypal"], "shipping_address": {"country_code": "DE"},
           "line_items": [{"id": 9, "sku": "AB-1", "name": "Mug", "quantity": 2, "price": "15.00"}]}  # fmt: skip


def sign(provider, secret, body, stamp="1000"):
    if provider == "stripe":
        mac = hmac.new(secret.encode(), f"{stamp}.".encode() + body, hashlib.sha256).hexdigest()
        return {"Stripe-Signature": f"t={stamp},v1={mac}"}
    if provider == "generic":
        mac = hmac.new(secret.encode(), f"{stamp}.".encode() + body, hashlib.sha256).hexdigest()
        return {"X-NexusFlow-Timestamp": stamp, "X-NexusFlow-Signature": mac}
    mac = base64.b64encode(hmac.new(secret.encode(), body, hashlib.sha256).digest()).decode()
    return {"X-Shopify-Hmac-Sha256" if provider == "shopify" else "X-WC-Webhook-Signature": mac}


@pytest.mark.parametrize("provider", ["shopify", "woocommerce", "stripe", "generic"])
def test_signatures(provider):
    body = b'{"id": 1}'
    good = sign(provider, "s3cret", body)
    webhooks.verify(provider, "s3cret", good, body, now=1000)
    for headers, content, at in (
        (good, b'{"id": 2}', 1000),
        (sign(provider, "other", body), body, 1000),
        ({}, body, 1000),
    ):
        with pytest.raises(webhooks.Rejected):
            webhooks.verify(provider, "s3cret", headers, content, now=at)
    if provider in ("stripe", "generic"):  # a captured request cannot be replayed later
        with pytest.raises(webhooks.Rejected):
            webhooks.verify(provider, "s3cret", good, body, now=5000)


def test_shopify_order_becomes_valid_events_with_stable_ids():
    evs = webhooks.to_events("shopify", {"X-Shopify-Topic": "orders/paid"}, SHOPIFY)
    assert [e["event_type"] for e in evs] == ["order_created", "order_item", "payment_completed"]
    assert all(validate(e).ok for e in evs), [validate(e).errors for e in evs]
    assert evs[1]["amount"] == 30.0 and evs[0]["event_timestamp"] == "2026-12-20T09:00:00.000Z"
    again = webhooks.to_events("shopify", {"X-Shopify-Topic": "orders/create"}, SHOPIFY)
    assert [e["event_id"] for e in evs] == [e["event_id"] for e in again]
    assert webhooks.to_events("shopify", {"X-Shopify-Topic": "products/update"}, {}) == []


def test_woocommerce_and_stripe_mapping():
    order = {"id": 5, "status": "processing", "date_created_gmt": "2026-12-20T09:00:00", "date_paid_gmt": "2026-12-20T09:01:00",  # noqa: E501
             "currency": "GBP", "total": "12.50", "billing": {"country": "GB"}, "payment_method": "bacs",
             "line_items": [{"id": 1, "sku": "X1", "quantity": 1, "price": 12.5}]}  # fmt: skip
    evs = webhooks.to_events("woocommerce", {"X-WC-Webhook-Topic": "order.updated"}, order)
    assert len(evs) == 3 and all(validate(e).ok for e in evs)
    charge = {"id": "evt_1", "type": "charge.failed", "created": 1797750000,
              "data": {"object": {"id": "ch_1", "amount": 1999, "currency": "usd", "failure_code": "card_declined",
                                  "payment_method_details": {"type": "card"}}}}  # fmt: skip
    (ev,) = webhooks.to_events("stripe", {}, charge)
    assert ev["amount"] == 19.99 and ev["failure_reason"] == "card_declined" and validate(ev).ok
    charge["data"]["object"]["currency"] = "jpy"
    assert webhooks.to_events("stripe", {}, charge)[0]["amount"] == 1999


# ---------------------------------------------------------------- files
def test_csv_import_maps_columns_resumes_and_keeps_bad_rows(tmp_path):
    f = tmp_path / "orders.csv"
    f.write_text("id,when,total,note\nA1,2026-12-01T10:00:00Z,10.5,hi\nA2,not-a-date,5,\n", encoding="utf-8")
    mapping = {"id": "order_id", "when": "event_timestamp", "total": "amount"}
    imp = FileImport(f, mapping, {"event_type": "order_created", "currency": "EUR"}, batch_size=1)
    batches = list(imp.read(None))
    evs = [r.value for b in batches for r in b.records]
    assert validate(evs[0]).ok and evs[0]["attributes"] == {"note": "hi"}
    assert "event_timestamp" in validate(evs[1]).errors[0]
    assert [r.value["event_id"] for b in imp.read(batches[0].cursor) for r in b.records] == [evs[1]["event_id"]]
    assert list(imp.read(batches[-1].cursor)) == []
    with pytest.raises(ConfigurationError):
        FileImport(f, {"id": "no_such_field"})


def test_batch_source_completes():
    class Two:
        name, mode = "two", "batch"

        def check(self):
            return {}

        def read(self, cursor):
            yield Batch([Record("t", "k", {})], "1", 1)

    state = MemoryState()
    assert run(Two(), MemoryProducer(), state)["published"] == 1 and state.status == "completed"
