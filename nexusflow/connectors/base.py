"""What every source connector shares: the interface, durable state, retry policy and the run loop.

Delivery: a batch is produced to Kafka, flushed, and only then is its cursor stored. A crash between the two
re-reads the batch, so delivery into Kafka is at least once; event ids are derived from the source's own ids,
and Silver and the warehouse de-duplicate on them.

A connector never falls back to another source. When its source is unavailable the state becomes
``disconnected`` with the error, the last successful ingestion time stays visible, and it keeps retrying.
"""

from __future__ import annotations

import json
import logging
import random
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

log = logging.getLogger("nexusflow.connectors")

NAMESPACE = uuid.UUID("0d0b8b2f-6a51-5a7e-8a3c-5b1f0a6f7c21")
MODES = ("live", "batch", "synthetic")

DDL = """
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.source_state (
    source TEXT PRIMARY KEY, mode TEXT NOT NULL CHECK (mode IN ('live', 'batch', 'synthetic')),
    status TEXT NOT NULL CHECK (status IN ('connecting', 'connected', 'disconnected', 'stopped', 'completed')),
    cursor TEXT, connected_since TIMESTAMPTZ, last_success_at TIMESTAMPTZ, last_event_at TIMESTAMPTZ,
    last_error TEXT, last_error_at TIMESTAMPTZ, received BIGINT NOT NULL DEFAULT 0,
    published BIGINT NOT NULL DEFAULT 0, filtered BIGINT NOT NULL DEFAULT 0, failed BIGINT NOT NULL DEFAULT 0,
    reconnects BIGINT NOT NULL DEFAULT 0, detail JSONB NOT NULL DEFAULT '{}',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
"""


class SourceError(Exception):
    """The source could not be read. ``retry_after`` is the wait the source asked for, in seconds."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class ConfigurationError(Exception):
    """Wrong or missing configuration: retrying cannot help."""


@dataclass
class Record:
    topic: str
    key: str
    value: dict[str, Any]


@dataclass
class Batch:
    """Records read together, and the cursor to continue after them."""

    records: list[Record]
    cursor: str | None = None
    received: int = 0
    filtered: Counter[str] = field(default_factory=Counter)  # reason -> records not selected by configuration
    last_event_at: datetime | None = None


class Connector(Protocol):
    name: str
    mode: str

    def check(self) -> dict[str, Any]:
        """Connect once and describe what was found; raises SourceError or ConfigurationError."""

    def read(self, cursor: str | None) -> Iterator[Batch]:
        """Batches from after ``cursor``. Ends when the source closes the connection or has no more data."""


def event_id(*parts: object) -> str:
    return str(uuid.uuid5(NAMESPACE, "|".join(map(str, parts))))


def backoff(attempt: int, base: float = 1.0, cap: float = 60.0) -> float:
    """Exponential back-off with full jitter, so many clients do not reconnect together."""
    return random.uniform(base / 2, min(cap, base * 2**attempt))


class State:
    """``monitoring.source_state``: one row per source, read by the API and the dashboard."""

    def __init__(self, dsn: str, source: str, mode: str) -> None:
        from nexusflow.warehouse.roles import run_ddl

        self.dsn, self.source, self.mode = dsn, source, mode
        with self._connect() as conn:
            run_ddl(conn, DDL)
            conn.execute(
                "INSERT INTO monitoring.source_state (source, mode, status) VALUES (%s, %s, 'connecting') "
                "ON CONFLICT (source) DO UPDATE SET mode = EXCLUDED.mode, status = 'connecting', updated_at = now()",
                (source, mode),
            )

    def _connect(self) -> Any:
        import psycopg

        return psycopg.connect(self.dsn, autocommit=True, connect_timeout=5)

    def cursor(self) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT cursor FROM monitoring.source_state WHERE source = %s", (self.source,)
            ).fetchone()
        return row[0] if row else None

    def committed(self, batch: Batch, published: int) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE monitoring.source_state SET status = 'connected', cursor = coalesce(%s, cursor), "
                "connected_since = coalesce(connected_since, now()), last_success_at = now(), "
                "last_event_at = greatest(last_event_at, %s), received = received + %s, published = published + %s, "
                "filtered = filtered + %s, updated_at = now() WHERE source = %s",
                (
                    batch.cursor,
                    batch.last_event_at,
                    batch.received,
                    published,
                    sum(batch.filtered.values()),
                    self.source,
                ),
            )

    def failed(self, error: str, records: int = 0) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE monitoring.source_state SET status = 'disconnected', connected_since = NULL, last_error = %s, "
                "last_error_at = now(), failed = failed + %s, reconnects = reconnects + 1, updated_at = now() "
                "WHERE source = %s",
                (error[:1000], records, self.source),
            )

    def finished(self, status: str, detail: dict[str, Any] | None = None) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE monitoring.source_state SET status = %s, connected_since = NULL, detail = detail || %s::jsonb, "
                "updated_at = now() WHERE source = %s",
                (status, json.dumps(detail or {}), self.source),
            )


def run(
    connector: Connector,
    producer: Any,
    state: State,
    *,
    should_stop: Callable[[], bool] = lambda: False,
    sleep: Callable[[float], None] = time.sleep,
    max_failures: int | None = None,
) -> Counter[str]:
    """Read, publish, commit; reconnect with back-off until stopped.

    A batch source returns when it is exhausted. ``max_failures`` limits consecutive failures (None: keep trying).
    """
    totals: Counter[str] = Counter()
    failures = 0
    while not should_stop():
        try:
            for batch in connector.read(state.cursor()):
                for r in batch.records:
                    producer.send(r.topic, r.key, {**r.value, "data_mode": connector.mode})
                undelivered = producer.flush(60)
                if undelivered:
                    raise SourceError(f"Kafka did not acknowledge {undelivered} records; the batch will be read again")
                state.committed(batch, len(batch.records))
                totals["received"] += batch.received
                totals["published"] += len(batch.records)
                totals.update({f"filtered_{k}": v for k, v in batch.filtered.items()})
                failures = 0
                if should_stop():
                    break
            if connector.mode != "live":
                state.finished("completed")
                return totals
            log.info("%s: connection closed by the source, resuming from the cursor", connector.name)
        except SourceError as exc:
            failures += 1
            totals["failures"] += 1
            wait = max(exc.retry_after or 0, backoff(min(failures, 8)))
            log.warning("%s disconnected: %s; retry %d in %.1f s", connector.name, exc, failures, wait)
            state.failed(str(exc))
            if max_failures is not None and failures >= max_failures:
                raise
            sleep(wait)
    state.finished("stopped")
    return totals


def now() -> datetime:
    return datetime.now(UTC)
