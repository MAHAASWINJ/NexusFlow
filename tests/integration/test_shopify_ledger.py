"""The webhook ledger, replay and reconciliation against a real PostgreSQL, rolled back afterwards."""

from __future__ import annotations

import psycopg
import pytest

from nexusflow.config import get_settings
from nexusflow.connectors.shopify import deliveries, mapping, sync
from nexusflow.warehouse.load import DDL as RAW_DDL
from tests.unit.test_connectors import MemoryProducer
from tests.unit.test_shopify import ORDER, SALT, SINCE, UNTIL, order_node, page, shop  # noqa: F401

pytestmark = pytest.mark.integration


@pytest.fixture
def conn():
    with psycopg.connect(get_settings().warehouse_dsn) as c:
        c.execute(deliveries.DDL)
        c.execute(RAW_DDL)
        c.execute("DELETE FROM monitoring.webhook_deliveries")
        yield c
        c.rollback()


def row(conn, ident="w-1"):
    return conn.execute("SELECT status, attempts, duplicates, replays, payload FROM monitoring.webhook_deliveries "
                        "WHERE webhook_id = %s", (ident,)).fetchone()  # fmt: skip


def test_delivery_life_cycle(conn):
    assert deliveries.receive(conn, "w-1", "orders/create", ORDER)
    deliveries.finish(conn, "w-1", "failed", error="Kafka down")
    assert deliveries.receive(conn, "w-1", "orders/create", ORDER)  # Shopify's retry is processed
    deliveries.finish(conn, "w-1", "published", 3)
    assert not deliveries.receive(conn, "w-1", "orders/create", ORDER)  # a repeat is not
    status, attempts, duplicates, _, payload = row(conn)
    assert (status, attempts, duplicates) == ("published", 3, 1)
    assert "example.org" not in str(payload) and payload["name"] == "#1001"


def test_replay_publishes_what_failed_with_the_original_ids(conn):
    deliveries.receive(conn, "w-1", "orders/create", ORDER)
    deliveries.finish(conn, "w-1", "failed", error="x")
    deliveries.receive(conn, "w-2", "orders/updated", ORDER)
    deliveries.finish(conn, "w-2", "published", 1)
    producer = MemoryProducer()
    out = deliveries.replay(conn, producer, SALT)
    assert out == {"selected": 1, "published": 1, "ignored": 0, "events": 3}
    original = mapping.webhook_events("orders/create", ORDER, None, SALT)
    assert [v["event_id"] for _, _, v in producer.sent[1:]] == [e["event_id"] for e in original]
    assert row(conn)[0] == "published" and row(conn)[3] == 1
    assert deliveries.replay(conn, producer, SALT)["selected"] == 0
    assert deliveries.replay(conn, producer, SALT, unpublished_only=False)["selected"] == 2


def test_reconciliation_publishes_only_what_the_warehouse_lacks(conn, shop):  # noqa: F811
    _, client, _ = shop({"Orders": lambda v: {"orders": page([order_node()])}})
    have = mapping.webhook_events("orders/create", ORDER, None, SALT)
    for ev in have:
        conn.execute("INSERT INTO raw.events (event_id, event_type, event_ts, kafka_ts, source) "
                     "VALUES (%s, %s, now(), now(), 'shopify')", (ev["event_id"], ev["event_type"]))  # fmt: skip
    producer = MemoryProducer()
    out = sync.reconcile(client, conn, producer, SINCE, UNTIL, SALT)
    assert out == {"orders_checked": 1, "events_expected": 5, "events_missing_and_published": 2}
    assert [v["event_type"] for _, _, v in producer.sent[1:]] == ["payment_completed", "refund_issued"]
