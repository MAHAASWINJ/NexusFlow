"""Record-level transforms used by the Spark job (via ``mapInPandas``) and unit-tested without Spark.

Validation is delegated to ``nexusflow.events.validation`` so Kafka consumers and Spark apply
identical rules.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, datetime

import pandas as pd

from nexusflow.events.schema import CANONICAL_FIELDS
from nexusflow.events.validation import validate

# Columns produced by ``parse_and_validate``; kept as a Spark DDL string so the job and tests agree.
STRING_FIELDS = [f for f in CANONICAL_FIELDS if f not in {"amount", "amount_usd", "quantity", "schema_version"}]
PARSED_DDL = ", ".join(
    [f"{f} STRING" for f in STRING_FIELDS]
    + [
        "amount DOUBLE",
        "amount_usd DOUBLE",
        "quantity INT",
        "schema_version INT",
        "is_valid BOOLEAN",
        "errors STRING",
        "raw_value STRING",
        "source_topic STRING",
        "source_partition INT",
        "source_offset BIGINT",
        "kafka_ts TIMESTAMP",
    ]
)
PARSED_COLUMNS = [part.split()[0] for part in PARSED_DDL.split(", ")]


def parse_and_validate(batches: Iterator[pd.DataFrame], now: datetime | None = None) -> Iterator[pd.DataFrame]:
    """Kafka rows (value, topic, partition, offset, kafka_ts) -> canonical columns + validity.

    Every input row yields exactly one output row: valid rows carry canonical fields, invalid rows
    carry ``errors`` (JSON list) and the raw payload, so nothing is lost between Bronze and Silver.
    """
    for pdf in batches:
        ts_now = now or datetime.now(UTC)
        rows = []
        for value, topic, partition, offset, kafka_ts in zip(
            pdf["value"], pdf["topic"], pdf["partition"], pdf["offset"], pdf["kafka_ts"], strict=True
        ):
            out: dict = dict.fromkeys(PARSED_COLUMNS)
            out.update(
                raw_value=value,
                source_topic=topic,
                source_partition=int(partition),
                source_offset=int(offset),
                kafka_ts=kafka_ts,
            )
            try:
                record = json.loads(value) if value is not None else None
            except (TypeError, ValueError) as exc:
                out.update(is_valid=False, errors=json.dumps([f"not valid JSON: {exc}"]))
                rows.append(out)
                continue
            result = validate(record, ts_now)
            if result.ok:
                out.update(result.valid_record, is_valid=True, errors=None)
            else:
                out.update(is_valid=False, errors=json.dumps(result.errors))
                if isinstance(record, dict):  # keep identifiers of rejected records for traceability
                    out["event_id"] = record.get("event_id") if isinstance(record.get("event_id"), str) else None
                    out["event_type"] = record.get("event_type") if isinstance(record.get("event_type"), str) else None
            rows.append(out)
        frame = pd.DataFrame(rows, columns=PARSED_COLUMNS)
        for col in ("quantity", "schema_version", "source_partition"):
            frame[col] = frame[col].astype("Int32")
        frame["source_offset"] = frame["source_offset"].astype("Int64")
        frame["amount"] = frame["amount"].astype("float64")
        frame["amount_usd"] = frame["amount_usd"].astype("float64")
        frame["is_valid"] = frame["is_valid"].astype(bool)
        yield frame
