"""Incremental load of the lakehouse into the PostgreSQL warehouse (``raw`` schema).

Usage: python -m nexusflow.warehouse.load

* ``raw.events``        Silver events, upserted on ``event_id`` (first copy wins). This is the final
                        de-duplication guard for duplicates that arrive more than 15 minutes apart and
                        so pass Silver's streaming de-duplication.
* ``raw.fraud_labels``  delayed fraud ground truth from Bronze (``ecommerce.labels``), latest label per order.
* ``raw.quarantine``    rejected records with their reasons, keyed by Kafka coordinates.

Only files committed to Spark's commit log and not yet recorded in ``raw.load_manifest`` are read, so
each run is incremental and a rerun loads nothing twice. Each file is loaded in its own transaction
together with its manifest row: a crash mid-run leaves no half-loaded file.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterable
from dataclasses import dataclass, field

import psycopg
import pyarrow.dataset as ds

from nexusflow import lake, logs
from nexusflow.config import Settings, get_settings
from nexusflow.lake import committed_files, table_path

log = logging.getLogger("nexusflow.warehouse.load")

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.load_manifest (
    source TEXT NOT NULL, file_path TEXT NOT NULL, rows_read BIGINT NOT NULL, rows_inserted BIGINT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (source, file_path));
CREATE TABLE IF NOT EXISTS raw.events (
    event_id UUID PRIMARY KEY, event_type TEXT NOT NULL, event_ts TIMESTAMPTZ NOT NULL,
    ingestion_ts TIMESTAMPTZ, kafka_ts TIMESTAMPTZ NOT NULL, processed_at TIMESTAMPTZ,
    customer_id TEXT, session_id TEXT, product_id TEXT, order_id TEXT,
    amount NUMERIC(12, 2), currency TEXT, amount_usd NUMERIC(12, 2), quantity INT, search_query TEXT,
    payment_method TEXT, failure_reason TEXT, device_type TEXT, device_os TEXT, country TEXT, source TEXT,
    schema_version INT, lateness_seconds DOUBLE PRECISION, is_late BOOLEAN,
    source_topic TEXT, source_partition INT, source_offset BIGINT,
    attributes JSONB, data_mode TEXT, loaded_at TIMESTAMPTZ NOT NULL DEFAULT now());
-- Warehouses created before event contract v3
ALTER TABLE raw.events ADD COLUMN IF NOT EXISTS attributes JSONB;
ALTER TABLE raw.events ADD COLUMN IF NOT EXISTS data_mode TEXT;
ALTER TABLE raw.events ALTER COLUMN customer_id DROP NOT NULL;
CREATE INDEX IF NOT EXISTS events_event_ts ON raw.events (event_ts);
CREATE INDEX IF NOT EXISTS events_customer_ts ON raw.events (customer_id, event_ts);
CREATE INDEX IF NOT EXISTS events_loaded_at ON raw.events (loaded_at);
-- answers the dashboard's ingestion totals from the index alone
CREATE INDEX IF NOT EXISTS events_kafka_ts ON raw.events (kafka_ts) INCLUDE (data_mode, is_late, event_ts);
CREATE TABLE IF NOT EXISTS raw.fraud_labels (
    order_id TEXT PRIMARY KEY, customer_id TEXT, is_fraud BOOLEAN NOT NULL,
    transaction_ts TIMESTAMPTZ, label_ts TIMESTAMPTZ NOT NULL, loaded_at TIMESTAMPTZ NOT NULL DEFAULT now());
-- Confirmed outcomes other than card/payment fraud, e.g. an edit that was reverted. One row per entity and kind.
CREATE TABLE IF NOT EXISTS raw.outcomes (
    entity_id TEXT NOT NULL, label_type TEXT NOT NULL, outcome BOOLEAN NOT NULL, source TEXT,
    occurred_at TIMESTAMPTZ, label_ts TIMESTAMPTZ NOT NULL, submitted_by TEXT,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (entity_id, label_type));
CREATE TABLE IF NOT EXISTS raw.quarantine (
    source_topic TEXT NOT NULL, source_partition INT NOT NULL, source_offset BIGINT NOT NULL,
    event_id TEXT, event_type TEXT, errors JSONB NOT NULL, raw_value TEXT, kafka_ts TIMESTAMPTZ,
    quarantined_at TIMESTAMPTZ, loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_topic, source_partition, source_offset));
"""

EVENT_COLUMNS = [
    "event_id",
    "event_type",
    "event_ts",
    "ingestion_ts",
    "kafka_ts",
    "processed_at",
    "customer_id",
    "session_id",
    "product_id",
    "order_id",
    "amount",
    "currency",
    "amount_usd",
    "quantity",
    "search_query",
    "payment_method",
    "failure_reason",
    "device_type",
    "device_os",
    "country",
    "source",
    "schema_version",
    "lateness_seconds",
    "is_late",
    "source_topic",
    "source_partition",
    "source_offset",
    "attributes",
    "data_mode",
]
LABEL_COLUMNS = ["order_id", "customer_id", "is_fraud", "transaction_ts", "label_ts"]
QUARANTINE_COLUMNS = [
    "source_topic",
    "source_partition",
    "source_offset",
    "event_id",
    "event_type",
    "errors",
    "raw_value",
    "kafka_ts",
    "quarantined_at",
]


@dataclass
class LoadResult:
    files: int = 0
    rows_read: int = 0
    rows_inserted: int = 0
    per_source: dict[str, dict[str, int]] = field(default_factory=dict)

    def add(self, source: str, read: int, inserted: int) -> None:
        self.files += 1
        self.rows_read += read
        self.rows_inserted += inserted
        s = self.per_source.setdefault(source, {"files": 0, "rows_read": 0, "rows_inserted": 0})
        s["files"] += 1
        s["rows_read"] += read
        s["rows_inserted"] += inserted


def ensure_schema(conn: psycopg.Connection) -> None:
    conn.execute(DDL)


def _pending(conn: psycopg.Connection, source: str, files: Iterable[str]) -> list[str]:
    done = {r[0] for r in conn.execute("SELECT file_path FROM raw.load_manifest WHERE source = %s", (source,))}
    return [f for f in files if f not in done]


def _dataset(path: str) -> ds.Dataset:
    return ds.dataset(path, format="parquet", filesystem=lake.filesystem(table_path()))


def _rows(path: str, columns: list[str]) -> list[tuple]:
    table = _dataset(path).to_table()
    present = [c for c in columns if c in table.column_names]
    data = table.select(present).to_pylist()
    return [tuple(r.get(c) for c in columns) for r in data]


def _copy_upsert(
    conn: psycopg.Connection,
    target: str,
    columns: list[str],
    rows: list[tuple],
    conflict: str,
    update: str | None = None,
) -> int:
    """COPY into a temporary table, then INSERT ... ON CONFLICT into the target; returns rows written."""
    cols = ", ".join(columns)
    conn.execute(f"CREATE TEMP TABLE IF NOT EXISTS _stage (LIKE {target} INCLUDING DEFAULTS) ON COMMIT DROP")
    with conn.cursor().copy(f"COPY _stage ({cols}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
    action = f"DO UPDATE SET {update}" if update else "DO NOTHING"
    cur = conn.execute(f"INSERT INTO {target} ({cols}) SELECT {cols} FROM _stage ON CONFLICT ({conflict}) {action}")
    inserted = cur.rowcount
    conn.execute("DROP TABLE _stage")
    return inserted


def load_events(conn: psycopg.Connection, s: Settings, result: LoadResult) -> None:
    for path in _pending(conn, "silver", committed_files(table_path("silver", "events", settings=s))):
        rows = _rows(path, EVENT_COLUMNS)
        with conn.transaction():
            n = _copy_upsert(conn, "raw.events", EVENT_COLUMNS, rows, "event_id")
            conn.execute(
                "INSERT INTO raw.load_manifest (source, file_path, rows_read, rows_inserted) "
                "VALUES ('silver', %s, %s, %s)",
                (path, len(rows), n),
            )
        result.add("silver", len(rows), n)


def load_labels(conn: psycopg.Connection, s: Settings, result: LoadResult) -> None:
    for path in _pending(conn, "bronze_labels", committed_files(table_path("bronze", "events", settings=s))):
        table = _dataset(path).to_table(columns=["topic", "value"])
        rows, outcomes = [], []
        for topic, value in zip(table.column("topic").to_pylist(), table.column("value").to_pylist(), strict=True):
            if topic != "ecommerce.labels":
                continue
            try:
                lbl = json.loads(value)
            except (TypeError, ValueError):
                continue
            if lbl.get("label_type") == "revert" and lbl.get("order_id") and lbl.get("label_timestamp"):
                outcomes.append(
                    (lbl["order_id"], "revert", bool(lbl.get("outcome")), lbl.get("source"),
                     lbl.get("transaction_timestamp"), lbl["label_timestamp"])
                )  # fmt: skip
            elif lbl.get("label_type", "fraud") == "fraud" and lbl.get("order_id") and "is_fraud" in lbl:
                rows.append(
                    (
                        lbl["order_id"],
                        lbl.get("customer_id"),
                        bool(lbl["is_fraud"]),
                        lbl.get("transaction_timestamp"),
                        lbl.get("label_timestamp"),
                    )
                )
        with conn.transaction():
            n = 0
            if outcomes:  # the first confirmation counts; the source may repeat it
                cols = ["entity_id", "label_type", "outcome", "source", "occurred_at", "label_ts"]
                n = _copy_upsert(conn, "raw.outcomes", cols, outcomes, "entity_id, label_type")
            if rows:
                # A later label for the same order replaces an earlier one (corrections).
                n += _copy_upsert(
                    conn,
                    "raw.fraud_labels",
                    LABEL_COLUMNS,
                    rows,
                    "order_id",
                    update="is_fraud = EXCLUDED.is_fraud, label_ts = EXCLUDED.label_ts, loaded_at = now() "
                    "WHERE raw.fraud_labels.label_ts <= EXCLUDED.label_ts",
                )
            conn.execute(
                "INSERT INTO raw.load_manifest (source, file_path, rows_read, rows_inserted) "
                "VALUES ('bronze_labels', %s, %s, %s)",
                (path, len(rows) + len(outcomes), n),
            )
        result.add("bronze_labels", len(rows) + len(outcomes), n)


def load_quarantine(conn: psycopg.Connection, s: Settings, result: LoadResult) -> None:
    base = table_path("quarantine", "events", settings=s)
    # Layout: quarantine/events/query_id=<streaming query>/batch_id=<n>/part-*.parquet
    files = lake.parquet_files(base)
    for path in _pending(conn, "quarantine", files):
        rows = _rows(path, QUARANTINE_COLUMNS)  # errors is already a JSON string (written by Spark)
        with conn.transaction():
            n = _copy_upsert(
                conn, "raw.quarantine", QUARANTINE_COLUMNS, rows, "source_topic, source_partition, source_offset"
            )
            conn.execute(
                "INSERT INTO raw.load_manifest (source, file_path, rows_read, rows_inserted) "
                "VALUES ('quarantine', %s, %s, %s)",
                (path, len(rows), n),
            )
        result.add("quarantine", len(rows), n)


def run(settings: Settings | None = None) -> LoadResult:
    s = settings or get_settings()
    t0 = time.monotonic()
    result = LoadResult()
    # Autocommit, so each `with conn.transaction()` below is a real BEGIN/COMMIT per file.
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        ensure_schema(conn)
        load_events(conn, s, result)
        load_labels(conn, s, result)
        load_quarantine(conn, s, result)
    log.info("loaded %d file(s) in %.1fs: %s", result.files, time.monotonic() - t0, result.per_source)
    return result


def main() -> None:
    logs.setup()
    run()


if __name__ == "__main__":
    main()
