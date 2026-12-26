"""Broker failure on the 3-broker cluster: replication factor 3, min.insync.replicas 2, acks=all.

Claims checked here, and nothing more: with one broker killed mid-stream, an idempotent acks=all producer
loses and duplicates nothing and leadership moves to a surviving broker; with two brokers down, no write
is acknowledged; restarted brokers rejoin the in-sync replica set.
"""

from __future__ import annotations

import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from nexusflow.kafka.topics import ensure_topics
from nexusflow.stack import broker_port
from tests.distributed.conftest import wait_for

pytestmark = pytest.mark.distributed
TOPIC = "dist.events"
PARTITIONS = 6


def _admin(bootstrap: str) -> AdminClient:
    return AdminClient({"bootstrap.servers": bootstrap})


def _partitions(bootstrap: str):
    return _admin(bootstrap).list_topics(TOPIC, timeout=15).topics[TOPIC].partitions


def _topic(bootstrap: str) -> None:
    # Never deleted (on Windows, deleting a topic on a running broker breaks its log directory).
    admin = _admin(bootstrap)
    if TOPIC not in admin.list_topics(timeout=15).topics:
        from confluent_kafka.admin import NewTopic

        fut = admin.create_topics(
            [NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=3, config={"min.insync.replicas": "2"})]
        )
        fut[TOPIC].result(timeout=30)
    wait_for(lambda: _healthy(bootstrap), 120, "all partitions with a full ISR")


def _healthy(bootstrap: str) -> bool:
    parts = _partitions(bootstrap)
    return len(parts) == PARTITIONS and all(len(p.isrs) == 3 and p.leader >= 0 for p in parts.values())


def _end_offsets(bootstrap: str) -> dict[int, int]:
    """End offset per partition. Right after the topic is created, the partition leader may not have the
    metadata yet (UNKNOWN_TOPIC_OR_PART from the broker, _UNKNOWN_PARTITION in the client), so this
    retries for up to 60 s."""
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"probe-{uuid.uuid4()}"})

    def read() -> dict[int, int] | None:
        try:
            return {p: c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=15)[1] for p in range(PARTITIONS)}
        except KafkaException as exc:
            if exc.args[0].code() not in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_PARTITION):
                raise
            return None

    try:
        return wait_for(read, 60, "every partition leader to know the topic")
    finally:
        c.close()


def _read(bootstrap: str, start: dict[int, int], run: str, expected: int) -> list[str]:
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"verify-{run}", "enable.auto.commit": False})
    c.assign([TopicPartition(TOPIC, p, o) for p, o in start.items()])
    seen: list[str] = []
    deadline = time.monotonic() + 120
    idle = 0
    try:
        while time.monotonic() < deadline and idle < 10:
            msgs = c.consume(5000, timeout=1)
            idle = 0 if msgs else idle + 1
            seen += [m.value().decode() for m in msgs if not m.error() and m.value().decode().startswith(run)]
            if len(seen) >= expected and idle >= 2:
                break
    finally:
        c.close()
    return seen


def producer(bootstrap: str, **extra) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "message.timeout.ms": 120_000,
            **extra,
        }
    )


def test_ensure_topics_uses_configured_replication(kafka_cluster):
    with pytest.raises(ValueError, match=r"min.insync.replicas"):
        ensure_topics(kafka_cluster, replication_factor=1, min_insync_replicas=2)


def test_leader_kill_mid_stream_loses_and_duplicates_nothing(kafka_cluster, cluster):
    _topic(kafka_cluster)
    start = _end_offsets(kafka_cluster)
    victim = _partitions(kafka_cluster)[0].leader
    run, n, kill_at = uuid.uuid4().hex[:8], 30_000, 10_000
    acked, errors = [0], []

    def on_delivery(err, msg):
        if err:
            errors.append(str(err))
        else:
            acked[0] += 1

    p = producer(kafka_cluster)
    killed_at = None
    try:
        for i in range(n):
            while True:
                try:
                    p.produce(TOPIC, key=str(i % 500), value=f"{run}:{i}", on_delivery=on_delivery)
                    break
                except BufferError:
                    p.poll(0.1)
            p.poll(0)
            if i == kill_at:  # the first third is acknowledged; the rest is produced during the failover
                assert p.flush(60) == 0
                cluster.kill(f"kafka-{victim}")
                killed_at = time.monotonic()
        assert p.flush(180) == 0, "messages still undelivered after 180 s"
        print(
            f"broker {victim} killed; remaining {n - kill_at} acknowledged {time.monotonic() - killed_at:.1f} s later"
        )
        assert killed_at is not None
        assert errors == []
        assert acked[0] == n

        parts = _partitions(kafka_cluster)
        assert parts[0].leader != victim and parts[0].leader in (1, 2, 3)
        assert all(victim not in p.isrs for p in parts.values())

        seen = _read(kafka_cluster, start, run, n)
        assert len(seen) == n, f"read {len(seen)} of {n}"
        assert len(set(seen)) == n  # no duplicates
    finally:
        cluster.start(f"kafka-{victim}")
    wait_for(lambda: _healthy(kafka_cluster), 180, "victim back in the ISR")


def test_two_brokers_down_means_no_acknowledged_writes(kafka_cluster, cluster):
    _topic(kafka_cluster)
    survivor = _partitions(kafka_cluster)[0].leader
    down = [n for n in (1, 2, 3) if n != survivor]
    for n in down:
        cluster.kill(f"kafka-{n}")
    try:
        results: list[str | None] = []
        p = producer(f"127.0.0.1:{broker_port(survivor)}", **{"message.timeout.ms": 20_000})
        for i in range(20):
            p.produce(TOPIC, key="k", value=f"lonely:{i}", on_delivery=lambda err, _m: results.append(err and str(err)))
        p.flush(40)
        assert len(results) == 20 and all(results), f"acknowledged with one broker: {results}"
    finally:
        for n in down:
            cluster.start(f"kafka-{n}")
    wait_for(lambda: _healthy(kafka_cluster), 180, "full ISR again")
    ok: list = []
    p = producer(kafka_cluster)
    p.produce(TOPIC, value="after-recovery", on_delivery=lambda err, _m: ok.append(err))
    p.flush(60)
    assert ok == [None]
