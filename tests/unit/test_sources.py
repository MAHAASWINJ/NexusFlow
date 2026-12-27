"""Mapping of the real datasets to events. The rows below copy the datasets' shapes and known defects."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from nexusflow.events import contracts, sources
from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate

SHIFT = timedelta(weeks=800)
NOW = datetime(2026, 12, 27, 12, tzinfo=UTC)


def line(**kw):
    return {"invoice": "536365", "code": "85123A", "description": "WHITE HANGING HEART T-LIGHT HOLDER", "quantity": 6,
            "price": 2.55, "customer": "17850", "country": "United Kingdom",
            "ts": datetime(2010, 12, 1, 8, 26, tzinfo=UTC), **kw}  # fmt: skip


def events(lines, invoice="536365"):
    return [e.value for e in sources.invoice_events(invoice, lines, SHIFT)]


def test_invoice_becomes_order_lines_and_payment_that_reconcile():
    evs = events([line(), line(code="71053", quantity=2, price=3.39)])
    assert [e["event_type"] for e in evs] == ["order_created", "order_item", "order_item", "payment_completed"]
    total = round(6 * 2.55 + 2 * 3.39, 2)
    assert evs[0]["amount"] == evs[-1]["amount"] == total == round(sum(e["amount"] for e in evs[1:3]), 2)
    assert evs[0]["customer_id"] == "C017850" and evs[0]["country"] == "GB"
    for e in evs:
        assert validate(e, NOW).ok, validate(e, NOW).errors
        assert not list(contracts.validator(3).iter_errors(e))


def test_unrecorded_facts_stay_absent():
    evs = events([line(customer=None, country="Unspecified")])
    for e in evs:
        assert not {"customer_id", "country", "device_type", "session_id"} & set(e)
        record = validate(e, NOW).valid_record
        assert record["customer_id"] is None and record["device_type"] is None


@pytest.mark.parametrize("bad", [{"price": 0.0}, {"quantity": -10}, {"price": -11062.06}])
def test_defective_lines_are_published_and_rejected_by_validation(bad):
    evs = events([line(), line(code="22423", **bad)])
    items = [e for e in evs if e["event_type"] == "order_item"]
    assert [validate(e, NOW).ok for e in items] == [True, False]
    assert evs[0]["amount"] == 15.3  # the defect does not leak into the order total


def test_credit_note_is_a_refund():
    (ev,) = events([line(invoice="C536379", quantity=-1, price=27.5)], "C536379")
    assert ev["event_type"] == "refund_issued" and ev["amount"] == 27.5
    assert validate(ev, NOW).ok


def test_ids_are_stable_and_unique_even_for_repeated_lines():
    rows = [line(), line(), line(quantity=1)]
    a, b = events(rows), events(rows)
    assert [e["event_id"] for e in a] == [e["event_id"] for e in b]
    assert len({e["event_id"] for e in a}) == len(a)


def test_shift_keeps_weekday_and_leaves_a_live_tail():
    s = sources.Shift.anchored(NOW)
    assert s.retail % timedelta(weeks=1) == timedelta(0)
    left = sources.RETAIL_END + s.retail - NOW
    assert timedelta(weeks=3) <= left <= timedelta(weeks=4)
    assert s.cards_start == datetime(2026, 12, 26, tzinfo=UTC)


def test_labels_are_delivered_after_their_transaction():
    from nexusflow.events.generator import Emission

    def gen():
        for i in range(5):
            at = NOW + timedelta(minutes=30 * i)
            yield Emission(Topics.TRANSACTIONS, str(i), {}, at)
            yield Emission(Topics.LABELS, str(i), {}, at + sources.LABEL_DELAY)

    out = list(sources._by_delivery(gen()))
    assert len(out) == 10
    assert [e.emit_at for e in out] == sorted(e.emit_at for e in out)


def test_v3_types_are_rejected_in_older_versions():
    ev = {**events([line()])[1], "schema_version": 1}
    assert "needs schema_version 3" in validate(ev, NOW).errors[0]
