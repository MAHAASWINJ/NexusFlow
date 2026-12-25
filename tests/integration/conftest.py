from __future__ import annotations

import uuid
from dataclasses import dataclass

import pytest
from confluent_kafka.admin import AdminClient, NewTopic

from nexusflow.config import get_settings


@dataclass
class KafkaTopics:
    bootstrap: str
    activity: str
    transactions: str
    dlq: str

    @property
    def ingest(self) -> tuple[str, str]:
        return self.activity, self.transactions


@pytest.fixture(scope="session")
def kafka_bootstrap() -> str:
    bootstrap = get_settings().kafka_bootstrap
    try:
        AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": 3000}).list_topics(timeout=5)
    except Exception as exc:  # broker not running: integration tests are skipped, not failed
        pytest.skip(f"Kafka not reachable at {bootstrap}: {exc}")
    return bootstrap


@pytest.fixture
def kafka_topics(kafka_bootstrap):
    """Fresh, isolated topics per test (3 partitions each), deleted afterwards."""
    run = uuid.uuid4().hex[:8]
    topics = KafkaTopics(kafka_bootstrap, f"test.{run}.activity", f"test.{run}.transactions", f"test.{run}.dlq")
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    names = [topics.activity, topics.transactions, topics.dlq]
    for fut in admin.create_topics([NewTopic(n, num_partitions=3, replication_factor=1) for n in names]).values():
        fut.result(timeout=30)
    yield topics
    for fut in admin.delete_topics(names).values():
        fut.result(timeout=30)
