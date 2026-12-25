"""Kafka ingestion against a real broker: produce, consume, validate, de-duplicate, dead-letter, replay."""
from __future__ import annotations

import json
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from confluent_kafka import Consumer

from nexusflow.events.generator import EventGenerator, FaultConfig, GeneratorConfig
from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate
from nexusflow.kafka.consumer import ConsumerConfig, ValidatingConsumer, committed_lag
from nexusflow.kafka.producer import EventProducer
from nexusflow.kafka.replay import replay_dlq, reset_group_to_timestamp

pytestmark = pytest.mark.integration


def publish(topics, n=2000, seed=11, faults=None):
    """Publish generated events to the test topics; returns the emissions (labels excluded)."""
    start = datetime.now(UTC) - timedelta(hours=2)  # in the past, so delivery times are never in the future
    g = EventGenerator(GeneratorConfig(seed=seed, start=start, events_per_second=5,
                                       faults=faults or FaultConfig()))
    producer = EventProducer(topics.bootstrap, dlq_topic=topics.dlq)
    sent = []
    for em in g.generate(n=n):
        if em.topic == Topics.LABELS:
            continue
        topic = topics.transactions if em.topic == Topics.TRANSACTIONS else topics.activity
        producer.send(topic, em.key, em.value)
        sent.append(em)
    assert producer.flush(60) == 0
    assert producer.stats["delivered"] == len(sent)
    return sent


def consumer(topics, group=None, handler=None, **kw):
    cfg = ConsumerConfig(topics.bootstrap, group or f"test-{uuid.uuid4().hex[:8]}", topics=topics.ingest,
                         dlq_topic=topics.dlq, **kw)
    return ValidatingConsumer(cfg, handler)


def read_all(bootstrap, topic, expected, timeout=30.0, idle=4.0):
    """Read ``topic`` from the start until ``expected`` records arrived (or, if None, until idle)."""
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"reader-{uuid.uuid4().hex[:8]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, deadline, last = [], time.monotonic() + timeout, time.monotonic()
    while time.monotonic() < deadline and (expected is None or len(out) < expected):
        batch = [json.loads(m.value()) for m in c.consume(500, timeout=1.0) if not m.error()]
        if batch:
            out += batch
            last = time.monotonic()
        elif expected is None and out and time.monotonic() - last > idle:
            break
    c.close()
    return out


def test_end_to_end_validation_dedup_and_dead_letter(kafka_topics):
    sent = publish(kafka_topics, n=3000)
    handled = []
    c = consumer(kafka_topics, handler=lambda rec, meta: handled.append(rec["event_id"]))
    c.run(max_records=len(sent), idle_timeout=20)
    c.close()

    expected_invalid = sum(not validate(e.value).ok for e in sent)
    valid_ids = [e.value["event_id"] for e in sent if validate(e.value).ok]
    s = c.stats
    assert s["consumed"] == len(sent)
    assert s["invalid"] == expected_invalid > 0
    assert s["consumed"] == s["valid"] + s["invalid"] + s["duplicates"]
    assert len(handled) == len(set(handled)) == len(set(valid_ids))  # each unique valid event handled once
    assert s["duplicates"] == len(valid_ids) - len(set(valid_ids)) > 0

    dlq = read_all(kafka_topics.bootstrap, kafka_topics.dlq, expected_invalid)
    assert len(dlq) == expected_invalid
    assert all(d["stage"] == "validate" and d["errors"] and d["source_topic"] in kafka_topics.ingest
               and d["source_offset"] is not None for d in dlq)
    assert sum(committed_lag(kafka_topics.bootstrap, c.cfg.group_id, kafka_topics.ingest).values()) == 0


def test_consumer_restart_resumes_without_loss_or_double_handling(kafka_topics):
    sent = publish(kafka_topics, n=1500, faults=FaultConfig.none())
    group, handled = f"restart-{uuid.uuid4().hex[:8]}", []
    first = consumer(kafka_topics, group, lambda r, m: handled.append(r["event_id"]), batch_size=200)
    first.run(max_records=600, idle_timeout=20)
    first.close()  # simulated restart: offsets committed per processed batch
    assert 0 < len(handled) < len(sent)
    lag = sum(committed_lag(kafka_topics.bootstrap, group, kafka_topics.ingest).values())
    assert lag == len(sent) - first.stats["consumed"]

    second = consumer(kafka_topics, group, lambda r, m: handled.append(r["event_id"]), batch_size=200)
    second.run(idle_timeout=10)
    second.close()
    assert sorted(handled) == sorted(e.value["event_id"] for e in sent)  # nothing lost, nothing twice


def test_handler_errors_are_retried_then_dead_lettered(kafka_topics):
    sent = publish(kafka_topics, n=300, faults=FaultConfig.none())
    flaky, poison = sent[10].value["event_id"], sent[20].value["event_id"]
    attempts: dict[str, int] = {}

    def handler(rec, meta):
        attempts[rec["event_id"]] = attempts.get(rec["event_id"], 0) + 1
        if rec["event_id"] == poison or (rec["event_id"] == flaky and attempts[flaky] == 1):
            raise RuntimeError("downstream unavailable")

    c = consumer(kafka_topics, handler=handler, retry_backoff_s=0.01)
    c.run(max_records=len(sent), idle_timeout=20)
    c.close()
    assert attempts[flaky] == 2 and attempts[poison] == 3
    assert c.stats["handled"] == len(sent) - 1
    dlq = read_all(kafka_topics.bootstrap, kafka_topics.dlq, 1)
    assert len(dlq) == 1 and dlq[0]["stage"] == "process" and dlq[0]["original"]["event_id"] == poison


def test_reset_group_to_timestamp_replays_later_records(kafka_topics):
    publish(kafka_topics, n=400, seed=1, faults=FaultConfig.none())
    time.sleep(1.5)
    cutoff = datetime.now(UTC)
    time.sleep(1.5)
    later = publish(kafka_topics, n=300, seed=2, faults=FaultConfig.none())
    group = f"replay-{uuid.uuid4().hex[:8]}"
    c = consumer(kafka_topics, group)
    c.run(idle_timeout=8)
    c.close()
    assert sum(committed_lag(kafka_topics.bootstrap, group, kafka_topics.ingest).values()) == 0

    reset_group_to_timestamp(kafka_topics.bootstrap, group, kafka_topics.ingest, cutoff)
    replayed = []
    again = consumer(kafka_topics, group, lambda r, m: replayed.append(r["event_id"]))
    again.run(idle_timeout=8)
    again.close()
    assert sorted(replayed) == sorted(e.value["event_id"] for e in later)


def test_dead_lettered_records_can_be_repaired_and_replayed(kafka_topics):
    faults = FaultConfig(missing_field_rate=0.2, **{k: 0 for k in (
        "duplicate_rate", "invalid_amount_rate", "late_event_rate", "out_of_order_rate",
        "invalid_timestamp_rate", "schema_v2_rate")})
    sent = publish(kafka_topics, n=800, faults=faults)
    c = consumer(kafka_topics)
    c.run(max_records=len(sent), idle_timeout=20)
    c.close()
    dead = c.stats["invalid"]
    missing_country = [e for e in sent if "missing_field" in e.faults and "country" not in e.value]
    assert dead > len(missing_country) > 0

    # Repair rule: a missing country is restored from the customer directory (the customer's home
    # country). Other missing fields have no trustworthy source and stay dead-lettered.
    home = {c["customer_id"]: c["home_country"] for c in EventGenerator(GeneratorConfig(seed=11)).customer_directory()}

    def repair(record, errors):
        if "country" in record or record.get("customer_id") not in home:
            return None
        return {**record, "country": home[record["customer_id"]]}

    stats = replay_dlq(kafka_topics.bootstrap, group_id=f"dlq-{uuid.uuid4().hex[:8]}", repair=repair,
                       dlq_topic=kafka_topics.dlq, source_topics=kafka_topics.ingest, idle_timeout=5)
    assert stats["examined"] == dead
    assert stats["replayed"] == len(missing_country)
    assert stats["still_invalid"] == dead - len(missing_country)

    replayed_ids = {e.value["event_id"] for e in missing_country}
    records = [r for t in kafka_topics.ingest for r in read_all(kafka_topics.bootstrap, t, None, timeout=15)]
    back = [r for r in records if r.get("event_id") in replayed_ids and r.get("country")]
    assert len(back) == len(replayed_ids) and all(validate(r).ok for r in back)


def test_consumer_group_members_split_partitions(kafka_topics):
    publish(kafka_topics, n=600, faults=FaultConfig.none())
    group = f"split-{uuid.uuid4().hex[:8]}"
    a, b = consumer(kafka_topics, group), consumer(kafka_topics, group)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        a.poll_batch()
        b.poll_batch()
        pa = {(tp.topic, tp.partition) for tp in a._consumer.assignment()}
        pb = {(tp.topic, tp.partition) for tp in b._consumer.assignment()}
        if pa and pb and len(pa | pb) == 6:
            break
    a.close()
    b.close()
    assert pa and pb and not pa & pb and len(pa | pb) == 6
