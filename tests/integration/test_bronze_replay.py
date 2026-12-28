"""Bronze replay republishes archived raw records unchanged (needs data already in Bronze)."""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, datetime

import pyarrow.compute as pc
import pytest

from nexusflow.events.schema import Topics
from nexusflow.kafka.replay import replay_bronze
from nexusflow.lake import read_table

pytestmark = pytest.mark.integration


def canonical(value: str | dict) -> str:
    return json.dumps(json.loads(value) if isinstance(value, str) else value, sort_keys=True)


def test_replay_one_day_of_bronze_into_an_isolated_topic(kafka_topics):
    bronze = read_table("bronze", "events", columns=["value", "topic", "ingest_date"])
    if bronze.num_rows == 0:
        pytest.skip("Bronze is empty; start the streaming job and publish events first")
    # The newest finished day: with a live source, records keep arriving in today's partition between the reads.
    days = sorted(pc.unique(bronze.column("ingest_date")).to_pylist())
    finished = [d for d in days if str(d) < datetime.now(UTC).date().isoformat()]
    day = (finished or days)[-1]
    today = bronze.filter(pc.equal(bronze.column("ingest_date"), day))
    counts = {r["values"]: r["counts"] for r in pc.value_counts(today.column("topic")).to_pylist()}
    topic = min(counts, key=lambda t: counts[t])  # the smallest: a live lake can hold very many records per day
    expected = today.filter(pc.equal(today.column("topic"), topic))

    with pytest.raises(ValueError):  # replaying into the live topics needs an explicit opt-in
        replay_bronze(
            kafka_topics.bootstrap, date_from=day, date_to=day, topics=[Topics.TRANSACTIONS], target_topic=lambda t: t
        )
    stats = replay_bronze(
        kafka_topics.bootstrap,
        date_from=day,
        date_to=day,
        topics=[topic],
        target_topic=lambda t: kafka_topics.replay,
    )
    assert stats[kafka_topics.replay] == expected.num_rows and stats["undelivered"] == 0

    got = kafka_topics.read(kafka_topics.replay, expected.num_rows, timeout=60)
    assert Counter(canonical(v) for v in got) == Counter(canonical(v) for v in expected.column("value").to_pylist())
