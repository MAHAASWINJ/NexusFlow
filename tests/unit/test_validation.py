from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from nexusflow.events.validation import format_timestamp, parse_timestamp, validate

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def payment(**overrides):
    rec = {
        "event_id": "0b7a5a1e-1c2d-4e5f-8a9b-0c1d2e3f4a5b",
        "event_type": "payment_completed",
        "event_timestamp": "2026-12-01T11:59:00.000Z",
        "ingestion_timestamp": "2026-12-01T11:59:01.250Z",
        "customer_id": "C000042",
        "session_id": "s-1",
        "order_id": "O000000000001",
        "amount": 120.5,
        "currency": "EUR",
        "payment_method": "card",
        "device_type": "mobile",
        "device_os": "ios",
        "country": "DE",
        "source": "payment-service",
        "schema_version": 1,
    }
    rec.update(overrides)
    return rec


def test_valid_v1_record_is_canonicalized():
    r = validate(payment(), NOW)
    assert r.ok, r.errors
    assert r.record["amount_usd"] == pytest.approx(130.14)  # 120.5 EUR at the fixed 1.08 rate
    assert r.record["event_timestamp"] == "2026-12-01T11:59:00.000Z"
    assert r.record["product_id"] is None and r.record["schema_version"] == 1


def test_schema_v2_is_normalized_to_canonical_fields():
    rec = payment(schema_version=2, amount="99.90")
    device = {"type": rec.pop("device_type"), "os": rec.pop("device_os")}
    rec["device"] = device
    r = validate(rec, NOW)
    assert r.ok, r.errors
    assert (r.record["device_type"], r.record["device_os"], r.record["amount"]) == ("mobile", "ios", 99.9)


@pytest.mark.parametrize("field", ["customer_id", "order_id", "amount", "payment_method", "event_timestamp"])
def test_missing_required_field_is_rejected(field):
    rec = payment()
    rec.pop(field)
    r = validate(rec, NOW)
    assert not r.ok and field in r.errors[0]


@pytest.mark.parametrize("amount", [-5, 0, "N/A", float("inf"), 1e9])
def test_invalid_amounts_are_rejected(amount):
    assert not validate(payment(amount=amount), NOW).ok


@pytest.mark.parametrize(
    "ts,reason",
    [
        ("not-a-timestamp", "unparseable"),
        ("31/12/2026 10:00", "unparseable"),
        ("1970-01-01T00:00:00Z", "implausibly old"),
        ("2999-01-01T00:00:00Z", "future"),
    ],
)
def test_invalid_timestamps_are_rejected(ts, reason):
    r = validate(payment(event_timestamp=ts), NOW)
    assert not r.ok and reason in r.errors[0]


def test_late_event_is_still_valid():
    late = format_timestamp(NOW - timedelta(hours=3))
    assert validate(payment(event_timestamp=late), NOW).ok


def test_small_clock_skew_is_tolerated_but_future_is_not():
    assert validate(payment(event_timestamp=format_timestamp(NOW + timedelta(minutes=2))), NOW).ok
    assert not validate(payment(event_timestamp=format_timestamp(NOW + timedelta(minutes=30))), NOW).ok


def test_unknown_type_version_and_malformed_ids():
    assert "unknown event_type" in validate(payment(event_type="teleport"), NOW).errors[0]
    assert "schema_version" in validate(payment(schema_version=7), NOW).errors[0]
    assert any("customer_id" in e for e in validate(payment(customer_id="alice"), NOW).errors)
    assert any("UUID" in e for e in validate(payment(event_id="123"), NOW).errors)
    assert any("currency" in e for e in validate(payment(currency="BTC"), NOW).errors)
    assert not validate("not a dict", NOW).ok


@pytest.mark.parametrize("qty,ok", [(1, True), (100, True), (0, False), (101, False), (2.5, False), (True, False)])
def test_quantity_bounds(qty, ok):
    rec = {
        "event_id": "0b7a5a1e-1c2d-4e5f-8a9b-0c1d2e3f4a5b",
        "event_type": "add_to_cart",
        "event_timestamp": "2026-12-01T11:00:00Z",
        "customer_id": "C000001",
        "session_id": "s",
        "product_id": "P00001",
        "quantity": qty,
        "device_type": "desktop",
        "country": "US",
        "source": "web-frontend",
        "schema_version": 1,
    }
    assert validate(rec, NOW).ok is ok


def test_naive_timestamps_are_taken_as_utc():
    assert parse_timestamp("2026-12-01T10:00:00") == datetime(2026, 12, 1, 10, tzinfo=UTC)
    assert parse_timestamp("2026-12-01T10:00:00+05:30") == datetime(2026, 12, 1, 4, 30, tzinfo=UTC)
