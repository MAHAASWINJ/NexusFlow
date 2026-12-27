"""Kafka topic definitions and idempotent creation."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from confluent_kafka.admin import NewTopic

from nexusflow.events.schema import Topics
from nexusflow.kafka.clients import AdminClient

log = logging.getLogger("nexusflow.kafka.topics")

DAY_MS = 24 * 3600 * 1000


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    retention_ms: int
    description: str


def topic_specs(partitions: int = 6) -> list[TopicSpec]:
    return [
        # Keyed by customer_id so one customer's events stay ordered within a partition.
        TopicSpec(Topics.ACTIVITY, partitions, 7 * DAY_MS, "browse, search, cart and checkout events"),
        TopicSpec(Topics.TRANSACTIONS, partitions, 7 * DAY_MS, "orders, payments, cancellations and refunds"),
        # Keyed by page, so one page's edits stay ordered.
        TopicSpec(Topics.EDITS, partitions, 7 * DAY_MS, "live wiki edits"),
        TopicSpec(Topics.SHOPIFY_RAW, 3, 7 * DAY_MS, "original Shopify payloads without personal data"),
        TopicSpec(Topics.DLQ, 3, 30 * DAY_MS, "records that failed parsing, validation or processing"),
        TopicSpec(Topics.LABELS, 3, 30 * DAY_MS, "delayed ground-truth labels for model monitoring"),
    ]


def ensure_topics(
    bootstrap: str,
    partitions: int = 6,
    timeout: float = 30.0,
    replication_factor: int | None = None,
    min_insync_replicas: int | None = None,
) -> list[str]:
    """Create missing topics; existing topics are left unchanged. Returns the names created.

    Replication defaults to the settings (``KAFKA_REPLICATION_FACTOR``, ``KAFKA_MIN_INSYNC_REPLICAS``).
    """
    from nexusflow.config import get_settings

    s = get_settings()
    rf = replication_factor or s.kafka_replication_factor
    min_isr = min_insync_replicas or s.kafka_min_insync_replicas
    if min_isr > rf:
        raise ValueError(f"min.insync.replicas {min_isr} > replication factor {rf}: every acks=all write would fail")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=timeout).topics)
    wanted = [spec for spec in topic_specs(partitions) if spec.name not in existing]
    if not wanted:
        return []
    futures = admin.create_topics(
        [
            NewTopic(
                spec.name,
                num_partitions=spec.partitions,
                replication_factor=rf,
                config={
                    "retention.ms": str(spec.retention_ms),
                    "cleanup.policy": "delete",
                    "min.insync.replicas": str(min_isr),
                },
            )
            for spec in wanted
        ]
    )
    for name, fut in futures.items():
        fut.result(timeout=timeout)
        log.info("created topic %s (replication %d, min.insync.replicas %d)", name, rf, min_isr)
    return [spec.name for spec in wanted]
