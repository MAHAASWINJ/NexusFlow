"""Read the local lakehouse from outside Spark, honouring Spark's file-sink commit log.

Spark's file sink lists the files of every committed micro-batch in ``<table>/_spark_metadata``.
Files written by an attempt that failed before committing may remain in the directory but are never
listed there, so a reader that simply lists the directory can see partial or duplicated batches.
``committed_files`` reads the log (latest ``N.compact`` file plus later batch files) instead.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.dataset as ds

from nexusflow.config import Settings, get_settings

_BATCH_FILE = re.compile(r"^(\d+)(\.compact)?$")


def table_path(*parts: str, settings: Settings | None = None) -> Path:
    return (settings or get_settings()).lake_root.joinpath(*parts)


def _local_path(uri: str) -> str:
    """file:///E:/lake/x.parquet -> E:/lake/x.parquet (and file:/x -> /x elsewhere)."""
    if not uri.startswith("file:"):
        return uri
    path = unquote(urlparse(uri).path)
    return path[1:] if re.match(r"^/[A-Za-z]:", path) else path


def committed_files(table: Path) -> list[str]:
    """Paths of the Parquet files committed to a Spark file-sink table."""
    log_dir = table / "_spark_metadata"
    if not log_dir.is_dir():
        return []
    batches: dict[int, tuple[Path, bool]] = {}
    for entry in log_dir.iterdir():
        m = _BATCH_FILE.match(entry.name)
        if m:
            batches[int(m.group(1))] = (entry, bool(m.group(2)))
    if not batches:
        return []
    compacts = [b for b, (_, is_compact) in batches.items() if is_compact]
    start = max(compacts) if compacts else min(batches)
    live: dict[str, None] = {}
    for b in sorted(x for x in batches if x >= start):
        for line in batches[b][0].read_text(encoding="utf-8").splitlines()[1:]:  # line 1 is the log version
            entry = json.loads(line)
            path = _local_path(entry["path"])
            if entry.get("action") == "delete":
                live.pop(path, None)
            else:
                live[path] = None
    return [p for p in live if Path(p).exists()]


def read_table(*parts: str, columns: list[str] | None = None, settings: Settings | None = None) -> pa.Table:
    """Read a committed Spark file-sink table (e.g. ``read_table("silver", "events")``) into Arrow."""
    base = table_path(*parts, settings=settings)
    files = committed_files(base)
    if not files:
        return pa.table({})
    dataset = ds.dataset(files, format="parquet", partitioning=ds.partitioning(flavor="hive"),
                         partition_base_dir=base.as_posix())
    return dataset.to_table(columns=columns)


def read_directory(*parts: str, columns: list[str] | None = None, settings: Settings | None = None) -> pa.Table:
    """Read every Parquet file under a directory (batch-written tables such as quarantine and daily Gold)."""
    base = table_path(*parts, settings=settings)
    if not base.exists():  # only a table that does not exist yet reads as empty
        return pa.table({})
    dataset = ds.dataset(base.as_posix(), format="parquet", partitioning="hive", exclude_invalid_files=True,
                         ignore_prefixes=[".", "_"])
    return dataset.to_table(columns=columns)
