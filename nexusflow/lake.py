"""Read the lakehouse from outside Spark, honouring Spark's file-sink commit log.

The lake is a local directory (``data/lake``) or, with ``NEXUSFLOW_LAKE_URI=s3://bucket/prefix``, an existing S3
bucket that Spark writes to directly. The functions here work on both.

Spark's file sink lists the files of every committed micro-batch in ``<table>/_spark_metadata``.
Files written by an attempt that failed before committing may remain in the directory but are never
listed there, so a reader that simply lists the directory can see partial or duplicated batches.
``committed_files`` reads the log (latest ``N.compact`` file plus later batch files) instead.
"""

from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.dataset as ds
from pyarrow import fs as pafs

from nexusflow.config import Settings, get_settings

# A local table is a Path; one on S3 is "bucket/key", the form pyarrow's S3 file system uses.
Table = Path | str
_BATCH_FILE = re.compile(r"^(\d+)(\.compact)?$")


def table_path(*parts: str, settings: Settings | None = None) -> Table:
    s = settings or get_settings()
    if s.lake_uri:
        return "/".join((s.lake_uri.removeprefix("s3://"), *parts))
    return s.lake_root.joinpath(*parts)


@lru_cache
def _s3(region: str | None, endpoint: str | None) -> pafs.FileSystem:
    options = {}
    if endpoint:  # S3-compatible storage
        url = urlparse(endpoint)
        options = {"endpoint_override": url.netloc, "scheme": url.scheme, "force_virtual_addressing": False}
    return pafs.S3FileSystem(region=region, **options)  # credentials: the standard AWS chain


def filesystem(table: Table) -> pafs.FileSystem:
    if isinstance(table, Path):
        return pafs.LocalFileSystem()
    s = get_settings()
    return _s3(s.aws_region, s.s3_endpoint_url)


def _files(fs: pafs.FileSystem, directory: str, recursive: bool = False) -> list[str]:
    selector = pafs.FileSelector(directory, recursive=recursive, allow_not_found=True)
    return [f.path for f in fs.get_file_info(selector) if f.type == pafs.FileType.File]


def _local_path(uri: str) -> str:
    """file:///E:/lake/x.parquet -> E:/lake/x.parquet (file:/x -> /x elsewhere); s3a://bucket/x -> bucket/x."""
    if uri.startswith(("s3a://", "s3://")):
        return unquote(uri.split("://", 1)[1])
    if not uri.startswith("file:"):
        return uri
    path = unquote(urlparse(uri).path)
    return path[1:] if re.match(r"^/[A-Za-z]:", path) else path


def committed_files(table: Table) -> list[str]:
    """Paths of the Parquet files committed to a Spark file-sink table."""
    fs = filesystem(table)
    base = table.as_posix() if isinstance(table, Path) else table
    batches: dict[int, tuple[str, bool]] = {}
    for path in _files(fs, f"{base}/_spark_metadata"):
        m = _BATCH_FILE.match(path.rsplit("/", 1)[-1])
        if m:
            batches[int(m.group(1))] = (path, bool(m.group(2)))
    if not batches:
        return []
    compacts = [b for b, (_, is_compact) in batches.items() if is_compact]
    start = max(compacts) if compacts else min(batches)
    live: dict[str, None] = {}
    for b in sorted(x for x in batches if x >= start):
        with fs.open_input_stream(batches[b][0]) as f:
            lines = f.read().decode("utf-8").splitlines()[1:]  # line 1 is the log version
        for line in lines:
            entry = json.loads(line)
            path = _local_path(entry["path"])
            if entry.get("action") == "delete":
                live.pop(path, None)
            else:
                live[path] = None
    if isinstance(table, Path):
        return [p for p in live if Path(p).exists()]
    present = set(_files(fs, base, recursive=True))
    return [p for p in live if p in present]


def parquet_files(table: Table) -> list[str]:
    """Every Parquet file under a batch-written table such as quarantine, without Spark's hidden files."""
    base = table.as_posix() if isinstance(table, Path) else table
    return sorted(
        p
        for p in _files(filesystem(table), base, recursive=True)
        if p.endswith(".parquet")
        and not any(part.startswith((".", "_")) for part in p[len(base) :].strip("/").split("/"))
    )


def read_table(*parts: str, columns: list[str] | None = None, settings: Settings | None = None) -> pa.Table:
    """Read a committed Spark file-sink table (e.g. ``read_table("silver", "events")``) into Arrow."""
    base = table_path(*parts, settings=settings)
    return _read(base, committed_files(base), columns)


def read_directory(*parts: str, columns: list[str] | None = None, settings: Settings | None = None) -> pa.Table:
    """Read every Parquet file under a directory (batch-written tables such as quarantine and daily Gold)."""
    base = table_path(*parts, settings=settings)
    return _read(base, parquet_files(base), columns)


def _read(base: Table, files: list[str], columns: list[str] | None) -> pa.Table:
    if not files:  # only a table that does not exist yet reads as empty
        return pa.table({})
    return ds.dataset(
        files, format="parquet", filesystem=filesystem(base), partitioning=ds.partitioning(flavor="hive"),
        partition_base_dir=base.as_posix() if isinstance(base, Path) else base,
    ).to_table(columns=columns)  # fmt: skip
