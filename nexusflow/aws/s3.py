"""Sync lakehouse layers between the local lake and an existing Amazon S3 bucket (boto3).

    python -m nexusflow.aws s3-sync push --layers gold silver [--dry-run]
    python -m nexusflow.aws s3-sync pull --layers gold [--dry-run]

``NEXUSFLOW_LAKE_S3_URI`` (s3://bucket/prefix) names the bucket; it must already exist, and this module
never creates buckets or changes their settings. A file is transferred when it is missing on the other
side or its size differs; nothing is ever deleted. Every action is printed with an ``[AWS S3]`` prefix,
and any AWS failure stops the sync with ``AwsError``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from nexusflow.aws import AwsError, describe_error, session

LAYERS = ("bronze", "silver", "quarantine", "gold")


def parse_uri(uri: str) -> tuple[str, str]:
    """s3://bucket/some/prefix -> ("bucket", "some/prefix")."""
    if not uri.startswith("s3://"):
        raise AwsError(f"not an s3:// URI: {uri}")
    bucket, _, prefix = uri[5:].partition("/")
    if not bucket:
        raise AwsError(f"no bucket in {uri}")
    return bucket, prefix.strip("/")


@dataclass
class SyncPlan:
    direction: str
    bucket: str
    transfers: list[tuple[str, str, int]] = field(default_factory=list)  # (local path, key, bytes)
    unchanged: int = 0

    @property
    def bytes(self) -> int:
        return sum(n for *_, n in self.transfers)


def _remote_sizes(client: Any, bucket: str, prefix: str) -> dict[str, int]:
    sizes: dict[str, int] = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/"):
        for obj in page.get("Contents", []):
            sizes[obj["Key"]] = obj["Size"]
    return sizes


def plan(direction: str, layers: list[str], lake_root: Path, uri: str, client: Any) -> SyncPlan:
    bucket, base = parse_uri(uri)
    try:
        client.head_bucket(Bucket=bucket)
    except Exception as exc:
        raise AwsError(f"bucket {bucket}: {describe_error(exc)} (NexusFlow never creates buckets)") from exc
    result = SyncPlan(direction, bucket)
    for layer in layers:
        if layer not in LAYERS:
            raise AwsError(f"unknown layer {layer!r}; choose from {', '.join(LAYERS)}")
        prefix = f"{base}/{layer}" if base else layer
        try:
            remote = _remote_sizes(client, bucket, prefix)
        except Exception as exc:
            raise AwsError(f"listing s3://{bucket}/{prefix}: {describe_error(exc)}") from exc
        local_dir = lake_root / layer
        local = (
            {f: f.stat().st_size for f in local_dir.rglob("*") if f.is_file() and not f.name.endswith(".crc")}
            if local_dir.is_dir()
            else {}
        )
        if direction == "push":
            for path, size in sorted(local.items()):
                key = f"{prefix}/{path.relative_to(local_dir).as_posix()}"
                if remote.get(key) == size:
                    result.unchanged += 1
                else:
                    result.transfers.append((str(path), key, size))
        elif direction == "pull":
            by_key = {f"{prefix}/{p.relative_to(local_dir).as_posix()}": s for p, s in local.items()}
            for key, size in sorted(remote.items()):
                if by_key.get(key) == size:
                    result.unchanged += 1
                else:
                    rel = key[len(prefix) + 1 :]
                    result.transfers.append((str(local_dir / rel), key, size))
        else:
            raise AwsError(f"direction must be push or pull, not {direction!r}")
    return result


def run(direction: str, layers: list[str], dry_run: bool = False, client: Any = None) -> SyncPlan:
    from nexusflow.config import get_settings

    s = get_settings()
    if not s.lake_s3_uri:
        raise AwsError("NEXUSFLOW_LAKE_S3_URI is not set (s3://existing-bucket/prefix); see docs/AWS_SETUP.md")
    try:
        client = client or session().client("s3")
    except Exception as exc:
        raise AwsError(f"S3 client: {describe_error(exc)}") from exc
    p = plan(direction, layers, s.lake_root, s.lake_s3_uri, client)
    verb = "would upload" if direction == "push" else "would download"
    print(f"[AWS S3] {direction} {', '.join(layers)} <-> s3://{p.bucket}: {len(p.transfers)} files to transfer "
          f"({p.bytes / 2**20:.1f} MB), {p.unchanged} unchanged")  # fmt: skip
    for local, key, size in p.transfers:
        if dry_run:
            print(f"[AWS S3] {verb} {key} ({size:,} bytes)")
            continue
        try:
            if direction == "push":
                client.upload_file(local, p.bucket, key)
            else:
                Path(local).parent.mkdir(parents=True, exist_ok=True)
                client.download_file(p.bucket, key, local)
        except Exception as exc:
            raise AwsError(f"{direction} {key}: {describe_error(exc)}") from exc
    if dry_run:
        print("[AWS S3] dry run: nothing transferred")
    return p
