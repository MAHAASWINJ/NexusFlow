"""Read the lakehouse (MinIO) from outside Spark, honouring Spark's file-sink commit log.

Spark's file sink lists the files of every committed micro-batch in ``<table>/_spark_metadata``.
Files written by an attempt that failed before committing may remain in the directory but are never
listed there, so a reader that simply lists the directory can see partial or duplicated batches.
``committed_files`` reads the log (latest ``N.compact`` file plus later batch files) instead.
"""
from __future__ import annotations

import json
import re
from functools import lru_cache

import pyarrow as pa
import pyarrow.dataset as ds
from pyarrow import fs

from nexusflow.config import Settings, get_settings

_BATCH_FILE = re.compile(r"^(\d+)(\.compact)?$")


@lru_cache
def _filesystem(endpoint: str, user: str, password: str) -> fs.S3FileSystem:
    scheme, _, host = endpoint.partition("://")
    return fs.S3FileSystem(endpoint_override=host, scheme=scheme, access_key=user, secret_key=password,
                           region="us-east-1")


def filesystem(settings: Settings | None = None) -> fs.S3FileSystem:
    s = settings or get_settings()
    return _filesystem(s.s3_endpoint, s.minio_root_user, s.minio_root_password.get_secret_value())


def table_path(*parts: str, settings: Settings | None = None) -> str:
    s = settings or get_settings()
    return "/".join([s.lake_bucket, *parts])


def committed_files(table: str, settings: Settings | None = None) -> list[str]:
    """Bucket-relative paths of the Parquet files committed to a Spark file-sink table."""
    f = filesystem(settings)
    log_dir = f"{table}/_spark_metadata"
    try:
        entries = f.get_file_info(fs.FileSelector(log_dir))
    except FileNotFoundError:
        return []
    batches: dict[int, tuple[str, bool]] = {}
    for e in entries:
        m = _BATCH_FILE.match(e.base_name)
        if m:
            batches[int(m.group(1))] = (e.path, bool(m.group(2)))
    if not batches:
        return []
    compacts = [b for b, (_, is_compact) in batches.items() if is_compact]
    start = max(compacts) if compacts else min(batches)
    live: dict[str, None] = {}
    for b in sorted(x for x in batches if x >= start):
        with f.open_input_stream(batches[b][0]) as stream:
            lines = stream.read().decode().splitlines()[1:]  # first line is the log version ("v1")
        for line in lines:
            entry = json.loads(line)
            path = entry["path"].split("://", 1)[-1]  # s3a://bucket/key -> bucket/key
            if entry.get("action") == "delete":
                live.pop(path, None)
            else:
                live[path] = None
    return list(live)


def read_table(*parts: str, columns: list[str] | None = None, settings: Settings | None = None) -> pa.Table:
    """Read a committed Spark file-sink table (e.g. ``read_table("silver", "events")``) into Arrow."""
    base = table_path(*parts, settings=settings)
    files = committed_files(base, settings)
    if not files:
        return pa.table({})
    dataset = ds.dataset(files, filesystem=filesystem(settings), format="parquet",
                         partitioning=ds.partitioning(flavor="hive"), partition_base_dir=base)
    return dataset.to_table(columns=columns)


def read_directory(*parts: str, columns: list[str] | None = None, settings: Settings | None = None) -> pa.Table:
    """Read every Parquet file under a directory (for tables written per batch, such as quarantine)."""
    base = table_path(*parts, settings=settings)
    f = filesystem(settings)
    # Only a table that does not exist yet reads as empty; connection and permission errors propagate,
    # so an unreachable lake is never mistaken for an empty one.
    if f.get_file_info(base).type == fs.FileType.NotFound:
        return pa.table({})
    dataset = ds.dataset(base, filesystem=f, format="parquet", partitioning="hive", exclude_invalid_files=True)
    return dataset.to_table(columns=columns)
