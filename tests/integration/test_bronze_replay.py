"""Bronze replay republishes archived raw records byte-for-byte (needs data already in Bronze)."""
from __future__ import annotations

import uuid
from collections import Counter

import pyarrow.compute as pc
import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from nexusflow.events.schema import Topics
from nexusflow.kafka.replay import replay_bronze
from nexusflow.lake import read_table

pytestmark = pytest.mark.integration


def test_replay_one_day_of_bronze_into_an_isolated_topic(kafka_bootstrap):
    bronze = read_table("bronze", "events", columns=["value", "topic", "ingest_date"])
    if bronze.num_rows == 0:
        pytest.skip("Bronze is empty; run the streaming profile first")
    day = pc.min(bronze.column("ingest_date")).as_py()
    expected = bronze.filter(pc.and_(pc.equal(bronze.column("ingest_date"), day),
                                     pc.equal(bronze.column("topic"), Topics.TRANSACTIONS)))
    target = f"test.{uuid.uuid4().hex[:8]}.replay"
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    admin.create_topics([NewTopic(target, num_partitions=3, replication_factor=1)])[target].result(30)
    try:
        with pytest.raises(ValueError):
            replay_bronze(kafka_bootstrap, date_from=day, date_to=day, target_topic=lambda t: t)
        stats = replay_bronze(kafka_bootstrap, date_from=day, date_to=day, topics=[Topics.TRANSACTIONS],
                              target_topic=lambda t: target)
        assert stats[target] == expected.num_rows and stats["undelivered"] == 0

        c = Consumer({"bootstrap.servers": kafka_bootstrap, "group.id": f"r-{uuid.uuid4().hex[:8]}",
                      "auto.offset.reset": "earliest"})
        c.subscribe([target])
        got: list[str] = []
        idle = 0
        while len(got) < expected.num_rows and idle < 10:
            msgs = [m for m in c.consume(500, timeout=1.0) if not m.error()]
            idle = 0 if msgs else idle + 1
            got += [m.value().decode() for m in msgs]
        c.close()
        assert Counter(got) == Counter(expected.column("value").to_pylist())
    finally:
        admin.delete_topics([target])[target].result(30)
