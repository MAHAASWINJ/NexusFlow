"""The Shopify feature model on invented events (no store): point-in-time windows, label, excluded orders."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from nexusflow.config import ROOT, get_settings

pytestmark = pytest.mark.integration
MODEL = ROOT / "warehouse" / "dbt" / "models" / "features" / "feat_shopify_customer_daily.sql"
DAY0 = datetime.now(UTC).replace(hour=12, minute=0, second=0, microsecond=0) - timedelta(days=60)


@pytest.fixture(scope="module")
def features():
    """{(customer, days after DAY0): row}, from the model's own SQL reading a temporary table."""
    events = [
        ("ann", "o1", "order_created", 0, 100, False), ("ann", "o1", "payment_completed", 0, 100, False),
        ("ann", "o2", "order_created", 10, 50, False), ("ann", "o2", "payment_failed", 10, 50, False),
        ("ann", "o2", "payment_completed", 10, 50, False), ("ann", "o1", "refund_issued", 12, 30, False),
        ("ben", "o3", "order_created", 5, 70, False), ("ben", "o4", "order_created", 6, 70, True),
        ("tess", "o5", "order_created", 5, 70, True), (None, "o6", "order_created", 5, 70, False),
    ]  # fmt: skip
    sql = MODEL.read_text(encoding="utf-8").replace("{{ ref('stg_shopify_events') }}", "shop_events")
    with psycopg.connect(get_settings().warehouse_dsn, row_factory=psycopg.rows.dict_row) as conn:
        conn.execute("CREATE TEMP TABLE shop_events (customer_id text, order_id text, event_type text, "
                     "event_ts timestamptz, amount numeric, is_test boolean)")  # fmt: skip
        for customer, order, kind, day, amount, test in events:
            conn.execute("INSERT INTO shop_events VALUES (%s, %s, %s, %s, %s, %s)",
                         (customer, order, kind, DAY0 + timedelta(days=day), amount, test))  # fmt: skip
        rows = conn.execute(sql).fetchall()  # type: ignore[arg-type]
        conn.rollback()
    return {(r["customer_id"], (r["snapshot_date"] - DAY0.date()).days): r for r in rows}


def test_a_row_knows_only_what_had_happened_by_then(features):
    first, before_refund, after = features["ann", 0], features["ann", 11], features["ann", 12]
    assert (first["orders_to_date"], first["paid_to_date"], first["days_since_last_order"]) == (1, 100, 0)
    assert (before_refund["orders_to_date"], before_refund["refunded_to_date"]) == (2, 0)
    assert (after["refunded_to_date"], after["failed_payments_30d"], after["days_since_last_order"]) == (30, 1, 2)
    midnight = datetime(DAY0.year, DAY0.month, DAY0.day, tzinfo=UTC) + timedelta(days=1)
    assert first["feature_ts"] == midnight  # usable only once the day is over


def test_thirty_day_window(features):
    assert (features["ann", 29]["orders_30d"], features["ann", 30]["orders_30d"]) == (2, 1)
    assert (features["ann", 29]["paid_30d"], features["ann", 30]["paid_30d"]) == (150, 50)


def test_label_only_when_its_window_has_passed(features):
    assert features["ann", 0]["label_order_next_30d"] == 1
    assert features["ann", 10]["label_order_next_30d"] == 0
    assert features["ann", 45]["label_order_next_30d"] is None
    assert max(day for name, day in features if name == "ann") == 59  # up to yesterday


def test_test_orders_and_guests_are_left_out(features):
    assert {name for name, _ in features} == {"ann", "ben"}
    assert features["ben", 10]["orders_to_date"] == 1
