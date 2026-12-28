"""Idempotent JSON event producer with retry handling and dead-lettering of permanent failures.

Delivery semantics: ``enable.idempotence`` with ``acks=all`` gives at-least-once delivery into
Kafka without producer-side duplicates from internal retries. A record whose delivery still fails
after librdkafka's retries (or that cannot be serialized) is written to the DLQ topic, never dropped
silently. Duplicates that exist in the source data are passed through; they are removed downstream.
"""

from __future__ import annotations

import json
import logging
import time
from collections import Counter, deque
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

from nexusflow.events.schema import Topics
from nexusflow.events.validation import format_timestamp
from nexusflow.kafka.dlq import dlq_headers, dlq_record

log = logging.getLogger("nexusflow.kafka.producer")


class EventProducer:
    def __init__(
        self,
        bootstrap: str,
        *,
        client_id: str = "nexusflow-producer",
        linger_ms: int = 20,
        dlq_topic: str = Topics.DLQ,
        extra_config: dict[str, Any] | None = None,
    ) -> None:
        self.dlq_topic = dlq_topic
        config = {
            "bootstrap.servers": bootstrap,
            "client.id": client_id,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": linger_ms,
            "batch.size": 131072,
            "message.send.max.retries": 10,
            "retry.backoff.ms": 200,
            "retry.backoff.max.ms": 5000,
            "delivery.timeout.ms": 120000,
            **(extra_config or {}),
        }
        self._producer = Producer(config)
        self.stats: Counter[str] = Counter()
        self._failed: deque[tuple[bytes | str | None, bytes, list[tuple[str, bytes]]]] = deque()  # to dead-letter

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is None:
            self.stats["delivered"] += 1
            return
        self.stats["delivery_failed"] += 1
        log.warning("delivery to %s failed permanently: %s", msg.topic(), err)
        if msg.topic() != self.dlq_topic:  # never loop on a failing DLQ
            errors = [f"delivery failed: {err.str()}"]
            record = dlq_record(original=msg.value(), errors=errors, stage="produce", source_topic=msg.topic())
            # Only noted here: this runs inside poll() or flush(), and polling again from there crashes the process.
            self._failed.append((msg.key(), record, dlq_headers("produce", errors, msg.topic())))
        else:
            self.stats["lost"] += 1

    def _dead_letter_failed(self) -> None:
        while self._failed:
            self._enqueue(self.dlq_topic, *self._failed.popleft())

    def _enqueue(
        self, topic: str, key: bytes | str | None, value: bytes, headers: list[tuple[str, bytes]] | None = None
    ) -> None:
        while True:
            try:
                self._producer.produce(topic, value=value, key=key, headers=headers, on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: serve delivery callbacks, then retry
                self.stats["backpressure"] += 1
                self._producer.poll(0.1)

    def _produce_raw(
        self, topic: str, key: bytes | str | None, value: bytes, headers: list[tuple[str, bytes]] | None = None
    ) -> None:
        self._enqueue(topic, key, value, headers)
        self.poll()

    def send(self, topic: str, key: str, value: dict[str, Any], *, stamp_ingestion: bool = True) -> None:
        """Serialize and enqueue one record; ``ingestion_timestamp`` is set to the current wall-clock time."""
        payload = dict(value)
        if stamp_ingestion:
            payload["ingestion_timestamp"] = format_timestamp(datetime.now(UTC))
        try:
            body = json.dumps(payload, allow_nan=False).encode()
        except (TypeError, ValueError) as exc:
            self.stats["serialization_failed"] += 1
            errors = [f"serialization failed: {exc}"]
            self._produce_raw(
                self.dlq_topic,
                key,
                dlq_record(original=repr(payload), errors=errors, stage="serialize", source_topic=topic),
                dlq_headers("serialize", errors, topic),
            )
            return
        headers = [
            ("event_type", str(payload.get("event_type", payload.get("label_type", ""))).encode()),
            ("schema_version", str(payload.get("schema_version", "")).encode()),
        ]
        self._produce_raw(topic, key, body, headers)
        self.stats["sent"] += 1

    def send_raw(
        self, topic: str, key: str | bytes | None, value: bytes, headers: list[tuple[str, bytes]] | None = None
    ) -> None:
        """Enqueue an already-serialized record unchanged (used for replays)."""
        self._produce_raw(topic, key, value, headers)
        self.stats["sent"] += 1

    def send_dlq(self, key: bytes | str | None, record: bytes, headers: list[tuple[str, bytes]]) -> None:
        """Enqueue an already-serialized dead-letter record (see ``nexusflow.kafka.dlq``)."""
        self._produce_raw(self.dlq_topic, key, record, headers)
        self.stats["dlq_sent"] += 1

    def poll(self, timeout: float = 0.0) -> None:
        """Serve delivery callbacks (for callers that wait between records)."""
        self._producer.poll(timeout)
        self._dead_letter_failed()

    def flush(self, timeout: float = 60.0) -> int:
        """Wait for outstanding deliveries; returns the number of records that are in no topic, not even the DLQ."""
        lost = self.stats["lost"]
        deadline = time.monotonic() + timeout
        remaining = self._producer.flush(timeout)
        while (remaining or self._failed) and time.monotonic() < deadline:
            self._dead_letter_failed()
            remaining = self._producer.flush(max(0.0, deadline - time.monotonic()))
        return remaining + len(self._failed) + self.stats["lost"] - lost
