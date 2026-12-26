"""The Spark mapInPandas transform, exercised with pandas only (no Spark needed)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from nexusflow.config import Settings
from nexusflow.lake import committed_files, read_directory, read_table
from streaming.transforms import PARSED_COLUMNS, parse_and_validate

NOW = datetime(2026, 12, 1, 12, tzinfo=UTC)
VIEW = {
    "event_id": "0b7a5a1e-1c2d-4e5f-8a9b-0c1d2e3f4a5b",
    "event_type": "product_view",
    "event_timestamp": "2026-12-01T11:00:00Z",
    "customer_id": "C000001",
    "session_id": "s",
    "product_id": "P00001",
    "device_type": "desktop",
    "country": "US",
    "source": "web-frontend",
    "schema_version": 1,
}


def run(values):
    pdf = pd.DataFrame(
        {
            "value": values,
            "topic": ["ecommerce.activity"] * len(values),
            "partition": range(len(values)),
            "offset": range(100, 100 + len(values)),
            "kafka_ts": [pd.Timestamp(NOW)] * len(values),
        }
    )
    return next(parse_and_validate(iter([pdf]), NOW))


def test_every_input_row_yields_one_output_row_with_the_declared_columns():
    out = run([json.dumps(VIEW), "{broken", None, json.dumps({**VIEW, "event_type": "order_created"})])
    assert list(out.columns) == PARSED_COLUMNS and len(out) == 4
    assert out["is_valid"].tolist() == [True, False, False, False]
    assert out["source_offset"].tolist() == [100, 101, 102, 103]  # traceability to Kafka/Bronze


def test_invalid_rows_keep_reasons_raw_payload_and_identifiers():
    out = run(["{broken", json.dumps({**VIEW, "amount": -1, "event_type": "order_created"})])
    assert "not valid JSON" in json.loads(out.loc[0, "errors"])[0]
    assert out.loc[0, "raw_value"] == "{broken"
    assert out.loc[1, "event_id"] == VIEW["event_id"] and out.loc[1, "event_type"] == "order_created"


def test_v2_records_are_normalized():
    v2 = {**VIEW, "schema_version": 2}
    v2["device"] = {"type": v2.pop("device_type"), "os": "ios"}
    row = run([json.dumps(v2)]).iloc[0]
    assert row["is_valid"] and row["device_type"] == "desktop" and row["device_os"] == "ios"


def test_committed_files_follows_the_spark_commit_log(tmp_path):
    """Only files listed in _spark_metadata count; uncommitted leftovers and deletions are excluded."""
    table = tmp_path / "silver" / "events"
    part = table / "event_date=2026-12-01"
    part.mkdir(parents=True)
    names = ["a.parquet", "b.parquet", "c.parquet", "orphan.parquet"]
    for n in names:
        pq.write_table(pa.table({"x": [1]}), part / n)
    log = table / "_spark_metadata"
    log.mkdir()

    def entry(name, action="add"):
        return json.dumps({"path": (part / name).as_uri(), "action": action})

    def write(name, *lines):
        (log / name).write_text("\n".join(["v1", *lines]), encoding="utf-8")

    write("0", entry("a.parquet"))
    write("1.compact", entry("a.parquet"), entry("b.parquet"))
    write("2", entry("c.parquet"), entry("a.parquet", "delete"))
    got = sorted(Path(p).name for p in committed_files(table))
    assert got == ["b.parquet", "c.parquet"]  # orphan never committed, a deleted in batch 2


def test_missing_tables_read_as_empty(tmp_path):
    settings = Settings(postgres_password="x", jwt_secret="test-secret", NEXUSFLOW_DATA_DIR=tmp_path)  # type: ignore[arg-type]
    assert read_table("silver", "events", settings=settings).num_rows == 0
    assert read_directory("gold", "daily_revenue", settings=settings).num_rows == 0
