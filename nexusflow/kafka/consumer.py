"""Validating consumer: consumer groups, at-least-once processing, de-duplication, retries and DLQ.

Processing contract:
1. Records are polled in batches from the subscribed topics (``enable.auto.commit`` is off).
2. Each record is parsed and validated with the shared rules. Failures go to the DLQ with the reason
   and the source topic, partition and offset.
3. Valid records whose ``event_id`` was seen recently are counted as duplicates and skipped. The
   de-duplication cache is in memory and bounded (``dedup_window`` records); after a restart, the
   downstream stores (Spark state, warehouse upserts on ``event_id``) remain the final guard.
4. The handler is called with retries and exponential backoff; a record that still fails is
   dead-lettered rather than blocking the partition forever.
5. Offsets are committed synchronously only after the whole batch was handled, so a crash replays
   at most the uncommitted batch: at-least-once, never at-most-once.
"""

from __future__ import annotations

import json
import logging
import time
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from confluent_kafka import KafkaError, KafkaException, TopicPartition

from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate
from nexusflow.kafka.clients import Consumer
from nexusflow.kafka.dlq import dlq_headers, dlq_record
from nexusflow.kafka.producer import EventProducer

log = logging.getLogger("nexusflow.kafka.consumer")

Handler = Callable[[dict[str, Any], dict[str, Any]], None]  # (canonical record, metadata)


class DedupCache:
    """Bounded insertion-ordered set of recently seen keys."""

    def __init__(self, max_size: int) -> None:
        self.max_size = max_size
        self._keys: OrderedDict[str, None] = OrderedDict()

    def seen(self, key: str) -> bool:
        """True if ``key`` was already seen; otherwise records it and returns False."""
        if key in self._keys:
            self._keys.move_to_end(key)
            return True
        self._keys[key] = None
        if len(self._keys) > self.max_size:
            self._keys.popitem(last=False)
        return False


@dataclass
class ConsumerConfig:
    bootstrap: str
    group_id: str
    topics: tuple[str, ...] = Topics.INGEST
    dlq_topic: str = Topics.DLQ
    auto_offset_reset: str = "earliest"
    batch_size: int = 500
    poll_timeout: float = 1.0
    max_handler_attempts: int = 3
    retry_backoff_s: float = 0.2
    dedup_window: int = 200_000
    validate_records: bool = True


class ValidatingConsumer:
    def __init__(
        self,
        config: ConsumerConfig,
        handler: Handler | None = None,
        dlq_producer: EventProducer | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.cfg = config
        self.handler = handler or (lambda record, meta: None)
        self.clock = clock
        self._consumer = Consumer(
            {
                "bootstrap.servers": config.bootstrap,
                "group.id": config.group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": config.auto_offset_reset,
                "partition.assignment.strategy": "cooperative-sticky",
                "session.timeout.ms": 15000,
            }
        )
        self._dlq = dlq_producer or EventProducer(
            config.bootstrap, client_id=f"{config.group_id}-dlq", dlq_topic=config.dlq_topic
        )
        self._dedup = DedupCache(config.dedup_window)
        self.stats: Counter[str] = Counter()
        self._subscribed = False

    def subscribe(self) -> None:
        if not self._subscribed:
            self._consumer.subscribe(list(self.cfg.topics))
            self._subscribed = True

    def _dead_letter(self, msg: Any, errors: list[str], stage: str) -> None:
        self.stats["dlq"] += 1
        self.stats[f"dlq:{stage}"] += 1
        self._dlq.send_dlq(
            msg.key(),
            dlq_record(
                original=msg.value(),
                errors=errors,
                stage=stage,
                source_topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
            ),
            dlq_headers(stage, errors, msg.topic()),
        )

    def _handle(self, record: dict[str, Any], meta: dict[str, Any], msg: Any) -> None:
        for attempt in range(1, self.cfg.max_handler_attempts + 1):
            try:
                self.handler(record, meta)
                self.stats["handled"] += 1
                return
            except Exception as exc:  # handler errors are retried, then dead-lettered
                self.stats["handler_errors"] += 1
                if attempt == self.cfg.max_handler_attempts:
                    log.warning("handler failed %d times for %s@%s: %s", attempt, msg.topic(), msg.offset(), exc)
                    self._dead_letter(msg, [f"handler failed after {attempt} attempts: {exc}"], "process")
                    return
                time.sleep(self.cfg.retry_backoff_s * 2 ** (attempt - 1))

    def process(self, msg: Any) -> None:
        self.stats["consumed"] += 1
        try:
            raw = json.loads(msg.value())
        except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._dead_letter(msg, [f"not valid JSON: {exc}"], "parse")
            return
        meta = {
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "kafka_timestamp_ms": msg.timestamp()[1],
        }
        if self.cfg.validate_records:
            result = validate(raw, self.clock() if self.clock else None)
            if not result.ok:
                self.stats["invalid"] += 1
                self._dead_letter(msg, result.errors, "validate")
                return
            record = result.valid_record
        else:
            record = raw
        key = str(record.get("event_id") or "")
        if key and self._dedup.seen(key):
            self.stats["duplicates"] += 1
            return
        self.stats["valid"] += 1
        self._handle(record, meta, msg)

    def poll_batch(self) -> int:
        """Poll, process and commit one batch. Returns the number of records consumed."""
        self.subscribe()
        msgs = self._consumer.consume(self.cfg.batch_size, timeout=self.cfg.poll_timeout)
        n = 0
        for msg in msgs:
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())
            self.process(msg)
            n += 1
        if n:
            self._dlq.flush(30)  # DLQ records are durable before their source offsets are committed
            self._consumer.commit(asynchronous=False)
            self.stats["commits"] += 1
        return n

    def run(
        self,
        *,
        max_records: int | None = None,
        idle_timeout: float | None = None,
        should_stop: Callable[[], bool] | None = None,
    ) -> None:
        """Consume until ``max_records`` were read, no record arrived for ``idle_timeout`` seconds, or stopped."""
        last = time.monotonic()
        while not (should_stop and should_stop()):
            n = self.poll_batch()
            if n:
                last = time.monotonic()
            if max_records is not None and self.stats["consumed"] >= max_records:
                return
            if idle_timeout is not None and time.monotonic() - last > idle_timeout:
                return

    def lag(self) -> dict[str, int]:
        """Consumer lag per ``topic[partition]`` for the currently assigned partitions."""
        out = {}
        assigned = self._consumer.assignment()
        positions = self._consumer.position(assigned) if assigned else []
        for tp in positions:
            low, high = self._consumer.get_watermark_offsets(tp, timeout=5)
            pos = tp.offset if tp.offset >= 0 else low
            out[f"{tp.topic}[{tp.partition}]"] = max(0, high - pos)
        return out

    def close(self) -> None:
        self._dlq.flush(30)
        self._consumer.close()


def committed_lag(bootstrap: str, group_id: str, topics: Iterable[str]) -> dict[str, int]:
    """Lag of a consumer group from its committed offsets (works while the group is not running)."""
    probe = Consumer({"bootstrap.servers": bootstrap, "group.id": group_id, "enable.auto.commit": False})
    try:
        meta = probe.list_topics(timeout=10)
        tps = [TopicPartition(t, p) for t in topics for p in meta.topics[t].partitions]
        out = {}
        for tp in probe.committed(tps, timeout=10):
            low, high = probe.get_watermark_offsets(tp, timeout=5)
            pos = tp.offset if tp.offset >= 0 else low
            out[f"{tp.topic}[{tp.partition}]"] = max(0, high - pos)
        return out
    finally:
        probe.close()
