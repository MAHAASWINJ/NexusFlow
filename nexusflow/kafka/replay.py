"""Event replay: rewind a consumer group, reprocess the dead-letter queue, or replay Bronze history.

* ``reset_group_to_timestamp``: re-read a topic from a point in time (Kafka retention permitting).
* ``replay_dlq``: repair and republish dead-lettered records.
* ``replay_bronze``: republish raw records archived in the lakehouse, for history older than Kafka
  retention. It targets a separate replay topic by default: replaying into the live topics would
  re-create Silver duplicates older than Silver's 15-minute de-duplication window.

Records that Bronze holds and Silver does not are found and republished by ``nexusflow.kafka.reconcile``.
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections import Counter
from collections.abc import Callable, Iterable
from datetime import date, datetime
from typing import Any

from confluent_kafka import TopicPartition

from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate
from nexusflow.kafka.clients import Consumer
from nexusflow.kafka.producer import EventProducer

log = logging.getLogger("nexusflow.kafka.replay")


def reset_group_to_timestamp(bootstrap: str, group_id: str, topics: Iterable[str], ts: datetime) -> dict[str, int]:
    """Point ``group_id``'s committed offsets at the first record at or after ``ts`` on every partition.

    The group must have no active members (stop its consumers first); its next run re-reads from there.
    Partitions with no record after ``ts`` are moved to their end offset.
    """
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": group_id, "enable.auto.commit": False})
    try:
        meta = c.list_topics(timeout=10)
        ms = int(ts.timestamp() * 1000)
        query = [TopicPartition(t, p, ms) for t in topics for p in meta.topics[t].partitions]
        resolved = c.offsets_for_times(query, timeout=15)
        commit = []
        for tp in resolved:
            offset = tp.offset
            if offset < 0:  # no record at/after ts: start from the end
                offset = c.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=5)[1]
            commit.append(TopicPartition(tp.topic, tp.partition, offset))
        c.commit(offsets=commit, asynchronous=False)
        return {f"{tp.topic}[{tp.partition}]": tp.offset for tp in commit}
    finally:
        c.close()


Repair = Callable[[dict[str, Any], list[str]], dict[str, Any] | None]


def replay_dlq(
    bootstrap: str,
    *,
    group_id: str = "nexusflow-dlq-replayer",
    repair: Repair | None = None,
    max_records: int | None = None,
    idle_timeout: float = 5.0,
    dlq_topic: str = Topics.DLQ,
    source_topics: Iterable[str] = Topics.INGEST,
    producer: EventProducer | None = None,
) -> Counter[str]:
    """Re-validate dead-lettered records and republish those that now pass to their source topic.

    ``repair(original, errors)`` may return a corrected record (or ``None`` to leave it dead). Records
    that still fail stay in the DLQ (they are not re-appended). Offsets are committed after each batch,
    so every DLQ record is examined once per replayer group.
    """
    stats: Counter[str] = Counter()
    producer = producer or EventProducer(bootstrap, client_id="nexusflow-dlq-replayer")
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    c.subscribe([dlq_topic])
    allowed = set(source_topics)
    idle = 0.0
    try:
        while max_records is None or stats["examined"] < max_records:
            msgs = c.consume(200, timeout=1.0)
            if not msgs:
                idle += 1.0
                if idle >= idle_timeout:
                    break
                continue
            idle = 0.0
            for msg in msgs:
                if msg.error():
                    continue
                stats["examined"] += 1
                entry = json.loads(msg.value())
                original, source = entry.get("original"), entry.get("source_topic")
                if isinstance(original, str):  # Spark stores the raw payload as text
                    with contextlib.suppress(json.JSONDecodeError):
                        original = json.loads(original)
                if not isinstance(original, dict) or source not in allowed:
                    stats["not_replayable"] += 1
                    continue
                candidate = repair(original, entry.get("errors", [])) if repair else original
                if candidate is None or not validate(candidate).ok:
                    stats["still_invalid"] += 1
                    continue
                producer.send(source, str(candidate.get("customer_id", "")), candidate, stamp_ingestion=False)
                stats["replayed"] += 1
            producer.flush(30)
            c.commit(asynchronous=False)
    finally:
        c.close()
    return stats


REPLAY_TOPIC_PREFIX = "ecommerce.replay."


def replay_bronze(
    bootstrap: str,
    *,
    date_from: date,
    date_to: date,
    topics: Iterable[str] = Topics.INGEST,
    target_topic: Callable[[str], str] | None = None,
    allow_live_topics: bool = False,
    producer: EventProducer | None = None,
) -> Counter[str]:
    """Republish Bronze records with ``ingest_date`` in [date_from, date_to] from the given source topics.

    Records are sent byte-for-byte with their original key. By default ``ecommerce.activity`` goes to
    ``ecommerce.replay.activity`` and so on (the target topics must exist). Sending to the live ingest
    topics requires ``allow_live_topics=True``.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    from nexusflow.lake import read_table

    def default_target(topic: str) -> str:
        return REPLAY_TOPIC_PREFIX + topic.split(".", 1)[-1]

    to_topic = target_topic or default_target
    wanted = list(topics)
    if not allow_live_topics and any(to_topic(t) in Topics.INGEST for t in wanted):
        raise ValueError("replaying into live ingest topics requires allow_live_topics=True")
    table = read_table("bronze", "events", columns=["key", "value", "topic", "ingest_date"])
    stats: Counter[str] = Counter()
    if table.num_rows == 0:
        return stats
    mask = pc.and_(
        pc.is_in(table.column("topic"), value_set=pa.array(wanted)),
        pc.and_(
            pc.greater_equal(table.column("ingest_date"), date_from),
            pc.less_equal(table.column("ingest_date"), date_to),
        ),
    )
    rows = table.filter(mask)
    producer = producer or EventProducer(bootstrap, client_id="nexusflow-bronze-replayer")
    for key, value, topic in zip(
        rows.column("key").to_pylist(), rows.column("value").to_pylist(), rows.column("topic").to_pylist(), strict=True
    ):
        producer.send_raw(to_topic(topic), key, value.encode(), [("replayed_from", b"bronze")])
        stats[to_topic(topic)] += 1
    remaining = producer.flush(120)
    stats["undelivered"] = remaining
    return stats
