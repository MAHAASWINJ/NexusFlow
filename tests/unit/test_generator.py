from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime

from nexusflow.events.generator import EventGenerator, FaultConfig, GeneratorConfig
from nexusflow.events.schema import ACTIVITY_TYPES, TRANSACTION_TYPES, Topics
from nexusflow.events.validation import parse_timestamp, validate
from nexusflow.kafka.consumer import DedupCache

START = datetime(2026, 12, 1, tzinfo=UTC)
LATER = datetime(2027, 1, 1, tzinfo=UTC)  # validation "now" safely after every generated event
CONTENT_FAULTS = {"missing_field", "invalid_amount", "invalid_timestamp"}


def run(seed=1, n=5000, faults=None):
    g = EventGenerator(GeneratorConfig(seed=seed, start=START, faults=faults or FaultConfig()))
    return g, list(g.generate(n=n)) + list(g.drain())


def test_same_seed_gives_identical_stream_and_different_seed_does_not():
    _, a = run(seed=3, n=800)
    _, b = run(seed=3, n=800)
    _, c = run(seed=4, n=800)
    assert [e.value for e in a] == [e.value for e in b]
    assert [e.value for e in a] != [e.value for e in c]


def test_fault_free_stream_is_entirely_valid():
    _, ems = run(faults=FaultConfig.none())
    events = [e for e in ems if e.topic != Topics.LABELS]
    assert events and all(validate(e.value, LATER).ok for e in events)
    assert all(e.fault is None for e in ems)


def test_only_content_faults_make_records_invalid():
    _, ems = run(n=20000)
    for e in ems:
        if e.topic == Topics.LABELS:
            continue
        if not validate(e.value, LATER).ok:
            assert e.faults & CONTENT_FAULTS, (e.fault, e.value)


def test_fault_rates_follow_configuration():
    g, _ = run(
        n=20000,
        faults=FaultConfig(
            duplicate_rate=0.05,
            missing_field_rate=0.02,
            invalid_amount_rate=0,
            late_event_rate=0.04,
            out_of_order_rate=0,
            invalid_timestamp_rate=0,
            schema_v2_rate=0.10,
        ),
    )
    n = sum(v for k, v in g.stats.items() if not k.startswith("fault:"))
    for fault, rate in {"duplicate": 0.05, "missing_field": 0.02, "late": 0.04, "schema_v2": 0.10}.items():
        observed = g.stats.get(f"fault:{fault}", 0) / n
        assert abs(observed - rate) < rate * 0.25, (fault, observed)
    assert "fault:invalid_amount" not in g.stats


def test_duplicates_repeat_the_same_event_id():
    _, ems = run(
        n=10000,
        faults=FaultConfig(
            duplicate_rate=0.05,
            **{
                k: 0
                for k in (
                    "missing_field_rate",
                    "invalid_amount_rate",
                    "late_event_rate",
                    "out_of_order_rate",
                    "invalid_timestamp_rate",
                    "schema_v2_rate",
                )
            },
        ),
    )
    dups = [e for e in ems if "duplicate" in e.faults]
    ids = Counter(e.value["event_id"] for e in ems if e.topic != Topics.LABELS)
    assert dups and all(ids[d.value["event_id"]] == 2 for d in dups)


def test_late_events_are_delivered_after_their_event_time():
    _, ems = run(n=10000)
    # Records whose timestamp was deliberately corrupted (e.g. year 2999) carry no meaningful event time.
    late = [e for e in ems if "late" in e.faults and "invalid_timestamp" not in e.faults]
    assert late
    assert all((e.emit_at - parse_timestamp(e.value["event_timestamp"])).total_seconds() >= 120 for e in late)


def test_topic_routing_and_labels_are_kept_out_of_events():
    _, ems = run(n=8000, faults=FaultConfig.none())
    for e in ems:
        if e.topic == Topics.LABELS:
            assert set(e.value) >= {"order_id", "is_fraud", "label_timestamp"}
            continue
        assert "is_fraud" not in e.value
        expected = Topics.TRANSACTIONS if e.value["event_type"] in TRANSACTION_TYPES else Topics.ACTIVITY
        assert e.topic == expected and e.value["event_type"] in ACTIVITY_TYPES | TRANSACTION_TYPES
        assert e.key == e.value["customer_id"]


def test_funnel_is_plausible_and_fraud_is_present():
    _, ems = run(n=30000, faults=FaultConfig.none())
    types = Counter(e.value.get("event_type") for e in ems)
    assert types["product_view"] > types["add_to_cart"] > types["checkout_started"] > types["payment_completed"] > 0
    labels = [e.value for e in ems if e.topic == Topics.LABELS]
    fraud_share = sum(lbl["is_fraud"] for lbl in labels) / len(labels)
    assert 0.005 < fraud_share < 0.10


def test_dedup_cache_is_bounded():
    cache = DedupCache(max_size=3)
    assert [cache.seen(k) for k in "abca"] == [False, False, False, True]
    for k in "defg":
        cache.seen(k)
    assert not cache.seen("b")  # evicted
