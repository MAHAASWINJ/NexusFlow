from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass, field

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from nexusflow.config import get_settings

# Prefect reads its API URL once, when first imported; set it before any test imports Prefect so flows run
# against the platform's Prefect server instead of starting a temporary one.
os.environ.setdefault("PREFECT_API_URL", f"http://127.0.0.1:{get_settings().prefect_port}/api")

# Fixed topics, created once and never deleted: on Windows, deleting a topic while the broker runs
# makes Kafka fail its whole log directory (it cannot rename memory-mapped files; see the runbook).
# Tests are isolated by offsets instead: each test only sees records produced after it started.
TEST_TOPICS = {"activity": "it.activity", "transactions": "it.transactions", "dlq": "it.dlq", "replay": "it.replay"}
TOPIC_CONFIG = {"segment.index.bytes": str(64 * 1024)}  # small preallocated index files (Windows does not sparse them)


@dataclass
class KafkaTopics:
    bootstrap: str
    activity: str
    transactions: str
    dlq: str
    replay: str
    start: dict[tuple[str, int], int] = field(default_factory=dict)  # end offsets when the test began

    @property
    def ingest(self) -> tuple[str, str]:
        return self.activity, self.transactions

    def position(self, group_id: str, topics: tuple[str, ...] | None = None) -> None:
        """Commit this test's start offsets for ``group_id`` so it skips earlier tests' records."""
        wanted = topics or self.ingest
        c = Consumer({"bootstrap.servers": self.bootstrap, "group.id": group_id, "enable.auto.commit": False})
        try:
            c.commit(
                offsets=[TopicPartition(t, p, o) for (t, p), o in self.start.items() if t in wanted], asynchronous=False
            )
        finally:
            c.close()

    def read(self, topic: str, expected: int | None, timeout: float = 30.0, idle: float = 4.0) -> list[dict]:
        """Records produced to ``topic`` since the test began: until ``expected`` arrived, or until idle."""
        c = Consumer(
            {
                "bootstrap.servers": self.bootstrap,
                "group.id": f"reader-{uuid.uuid4().hex[:8]}",
                "enable.auto.commit": False,
            }
        )
        c.assign([TopicPartition(t, p, o) for (t, p), o in self.start.items() if t == topic])
        out: list[dict] = []
        deadline, last = time.monotonic() + timeout, time.monotonic()
        try:
            while time.monotonic() < deadline and (expected is None or len(out) < expected):
                batch = [json.loads(m.value()) for m in c.consume(500, timeout=1.0) if not m.error()]
                if batch:
                    out += batch
                    last = time.monotonic()
                elif expected is None and time.monotonic() - last > idle:
                    break
        finally:
            c.close()
        return out


@pytest.fixture(scope="session")
def kafka_bootstrap() -> str:
    bootstrap = get_settings().kafka_bootstrap
    try:
        AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": 3000}).list_topics(timeout=5)
    except Exception as exc:  # broker not running: integration tests are skipped, not failed
        pytest.skip(f"Kafka not reachable at {bootstrap}: {exc}")
    return bootstrap


@pytest.fixture(scope="session")
def _test_topics(kafka_bootstrap) -> dict[str, int]:
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    existing = admin.list_topics(timeout=10).topics
    missing = [
        NewTopic(n, num_partitions=3, replication_factor=1, config=TOPIC_CONFIG)
        for n in TEST_TOPICS.values()
        if n not in existing
    ]
    for fut in admin.create_topics(missing).values() if missing else []:
        fut.result(timeout=30)
    deadline = time.monotonic() + 60
    while True:  # newly created partitions need a leader before offsets can be queried
        meta = admin.list_topics(timeout=10).topics
        ready = all(
            n in meta and meta[n].partitions and all(p.leader >= 0 for p in meta[n].partitions.values())
            for n in TEST_TOPICS.values()
        )
        if ready or time.monotonic() > deadline:
            break
        time.sleep(1)
    return {n: len(meta[n].partitions) for n in TEST_TOPICS.values()}


def _end_offset(consumer: Consumer, topic: str, partition: int, timeout_s: float = 30) -> int:
    """End offset, retried while a freshly created partition is still electing its leader."""
    from confluent_kafka import KafkaException

    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)[1]
        except KafkaException:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


@pytest.fixture
def kafka_topics(kafka_bootstrap, _test_topics) -> KafkaTopics:
    c = Consumer({"bootstrap.servers": kafka_bootstrap, "group.id": "it-offsets"})
    try:
        start = {(t, p): _end_offset(c, t, p) for t, n in _test_topics.items() for p in range(n)}
    finally:
        c.close()
    return KafkaTopics(kafka_bootstrap, start=start, **TEST_TOPICS)
