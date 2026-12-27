"""A lake on S3: addresses, Spark options and the readers, on an in-memory file system."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs as pafs

from nexusflow import lake
from nexusflow.config import Settings, get_settings
from streaming import session


@pytest.fixture
def on_s3(monkeypatch, tmp_path):
    for k, v in {
        "NEXUSFLOW_LAKE_URI": "s3://bucket/lake/", "AWS_REGION": "eu-north-1", "NEXUSFLOW_DATA_DIR": str(tmp_path),
        "POSTGRES_PASSWORD": "x", "JWT_SECRET": "x" * 32,
    }.items():  # fmt: skip
        monkeypatch.setenv(k, v)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_spark_and_the_readers_use_the_same_place(on_s3):
    assert session.lake_path("silver", "events") == "s3a://bucket/lake/silver/events"
    assert lake.table_path("silver", "events") == "bucket/lake/silver/events"
    assert session.s3a_options()["spark.hadoop.fs.s3a.endpoint.region"] == "eu-north-1"
    assert "s3" not in session.checkpoint_path("silver")  # checkpoints stay on a disk


def test_no_s3_options_for_a_local_lake(monkeypatch):
    monkeypatch.setenv("NEXUSFLOW_LAKE_URI", "")
    get_settings.cache_clear()
    assert session.s3a_options() == {} and session.lake_path("gold").startswith("file:")
    get_settings.cache_clear()


def test_a_wrong_address_is_refused():
    with pytest.raises(ValueError, match="s3://bucket"):
        Settings(NEXUSFLOW_LAKE_URI="https://bucket.s3.amazonaws.com", postgres_password="x", jwt_secret="x" * 32)


def test_only_committed_files_are_read(on_s3, monkeypatch):
    memory = pafs._MockFileSystem()
    monkeypatch.setattr(lake, "_s3", lambda *_: memory)
    base = "bucket/lake/silver/events"
    memory.create_dir(f"{base}/_spark_metadata", recursive=True)
    for day, name in ((1, "a"), (2, "b"), (2, "uncommitted")):
        memory.create_dir(f"{base}/event_date=2026-12-0{day}", recursive=True)
        pq.write_table(
            pa.table({"event_id": [name]}), f"{base}/event_date=2026-12-0{day}/{name}.parquet", filesystem=memory
        )
    entries = [f"s3a://{base}/event_date=2026-12-01/a.parquet", f"s3a://{base}/event_date=2026-12-02/b.parquet"]
    for i, path in enumerate(entries):
        with memory.open_output_stream(f"{base}/_spark_metadata/{i}") as out:
            out.write(("v1\n" + json.dumps({"path": path, "action": "add"})).encode())
    table = lake.read_table("silver", "events")
    assert sorted(table["event_id"].to_pylist()) == ["a", "b"]
    assert "event_date" in table.column_names  # the partition column comes from the directory name
    assert lake.read_directory("silver", "events", columns=["event_id"]).num_rows == 3
    assert lake.read_table("silver", "missing").num_rows == 0
