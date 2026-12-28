"""Object storage on any S3-compatible server: SeaweedFS on this machine by default (`stack up storage`).

    python -m nexusflow.objectstore init                          # create the bucket if it is missing
    python -m nexusflow.objectstore status                        # write, read and delete a probe; show sizes
    python -m nexusflow.objectstore push [areas...] [--dry-run]   # copy local files that are new or changed
    python -m nexusflow.objectstore pull [areas...] [--dry-run]   # fetch files that are missing locally
    python -m nexusflow.objectstore cleanup [--days N] --yes      # delete old copies (without --yes: only list)

The bucket has two parts. ``lake/`` is the lake itself when ``STORAGE_BACKEND=s3``. ``copy/`` holds copies of local
files: the lake layers (bronze, silver, quarantine, gold) and the model artifacts (models). ``cleanup`` only ever
touches ``copy/``, and there only files that are gone locally and older than the retention.

The client is pyarrow's S3 file system, which the platform already uses for Parquet. A failure raises
``StorageError``; nothing falls back to the local disk silently.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlparse

from pyarrow import fs as pafs

from nexusflow.config import Settings, get_settings

AREAS = ("bronze", "silver", "quarantine", "gold", "models")


class StorageError(RuntimeError):
    """The object store refused a request, cannot be reached or is not configured."""


@lru_cache
def _client(endpoint: str, region: str, access_key: str, secret_key: str) -> pafs.S3FileSystem:
    url = urlparse(endpoint)
    return pafs.S3FileSystem(
        access_key=access_key, secret_key=secret_key, region=region, endpoint_override=url.netloc, scheme=url.scheme,
        force_virtual_addressing=False, allow_bucket_creation=True, connect_timeout=5, request_timeout=60,
        retry_strategy=pafs.AwsStandardS3RetryStrategy(max_attempts=5),
    )  # fmt: skip


def filesystem(settings: Settings | None = None) -> pafs.FileSystem:
    s = settings or get_settings()
    if not (s.s3_access_key and s.s3_secret_key):
        raise StorageError("S3_ACCESS_KEY and S3_SECRET_KEY are not set (docs/OBJECT_STORAGE.md)")
    return _client(
        s.s3_endpoint_url, s.s3_region, s.s3_access_key.get_secret_value(), s.s3_secret_key.get_secret_value()
    )


def local_root(area: str, s: Settings) -> Path:
    if area not in AREAS:
        raise StorageError(f"unknown area {area!r}; choose from {', '.join(AREAS)}")
    return s.mlflow_artifact_root if area == "models" else s.lake_root / area


def _reason(exc: Exception) -> str:
    text = " ".join(str(exc).split())
    return text[:300]


def init(s: Settings, fs: pafs.FileSystem | None = None) -> bool:
    """Create the bucket; True if it was missing."""
    fs = fs or filesystem(s)
    try:
        if fs.get_file_info(s.s3_bucket).type != pafs.FileType.NotFound:
            return False
        fs.create_dir(s.s3_bucket)
    except OSError as exc:
        raise StorageError(f"bucket {s.s3_bucket} on {s.s3_endpoint_url}: {_reason(exc)}") from exc
    return True


def init_when_ready(s: Settings, seconds: float = 60) -> bool:
    """``init`` for a server that may still be starting: its port opens before it can store anything."""
    end, created = time.monotonic() + seconds, False
    while True:
        try:
            created = init(s) or created
            probe(s)
            return created
        except StorageError:
            if time.monotonic() > end:
                raise
            time.sleep(1)


def probe(s: Settings, fs: pafs.FileSystem | None = None) -> None:
    """Write, read and delete a small object; raises StorageError when any of it fails."""
    fs = fs or filesystem(s)
    path, content = f"{s.s3_bucket}/health-{uuid.uuid4().hex}", uuid.uuid4().bytes
    try:
        if fs.get_file_info(s.s3_bucket).type == pafs.FileType.NotFound:
            raise StorageError(f"bucket {s.s3_bucket} does not exist; run: python -m nexusflow.objectstore init")
        with fs.open_output_stream(path) as out:
            out.write(content)
        with fs.open_input_stream(path) as f:
            same = f.read() == content
        fs.delete_file(path)
    except OSError as exc:
        raise StorageError(f"{s.s3_endpoint_url}: {_reason(exc)}") from exc
    if not same:
        raise StorageError(f"{s.s3_endpoint_url} returned other bytes than were written")


def _remote(fs: pafs.FileSystem, prefix: str) -> dict[str, pafs.FileInfo]:
    selector = pafs.FileSelector(prefix, recursive=True, allow_not_found=True)
    return {f.path[len(prefix) + 1 :]: f for f in fs.get_file_info(selector) if f.type == pafs.FileType.File}


def _local(root: Path) -> dict[str, int]:
    if not root.is_dir():
        return {}
    files: dict[str, int] = {}
    for p in root.rglob("*"):
        # Hadoop's checksum files and files that Spark is still writing are not copied.
        if p.name.endswith(".crc") or "_temporary" in p.parts or p.name.endswith(".tmp"):
            continue
        try:
            if p.is_file():
                files[p.relative_to(root).as_posix()] = p.stat().st_size
        except FileNotFoundError:  # removed while listing
            continue
    return files


@dataclass
class Plan:
    direction: str
    transfers: list[tuple[Path, str, int]] = field(default_factory=list)  # (local file, object, bytes)
    unchanged: int = 0

    @property
    def bytes(self) -> int:
        return sum(n for *_, n in self.transfers)


def plan(direction: str, areas: list[str], s: Settings, fs: pafs.FileSystem) -> Plan:
    """Files that are missing on the other side or have another size there."""
    result = Plan(direction)
    for area in areas:
        root, prefix = local_root(area, s), f"{s.s3_bucket}/copy/{area}"
        try:
            remote = {k: f.size for k, f in _remote(fs, prefix).items()}
        except OSError as exc:
            raise StorageError(f"listing {prefix}: {_reason(exc)}") from exc
        local = _local(root)
        source, other = (local, remote) if direction == "push" else (remote, local)
        for name, size in sorted(source.items()):
            if other.get(name) == size:
                result.unchanged += 1
            else:
                result.transfers.append((root / name, f"{prefix}/{name}", size))
    return result


def sync(
    direction: str, areas: list[str], s: Settings, dry_run: bool = False, fs: pafs.FileSystem | None = None
) -> Plan:
    fs = fs or filesystem(s)
    p = plan(direction, areas, s, fs)
    verb = "would copy" if dry_run else "copying"
    print(f"{direction} {', '.join(areas)}: {verb} {len(p.transfers)} files ({p.bytes / 2**20:.1f} MB), "
          f"{p.unchanged} unchanged")  # fmt: skip
    if dry_run:
        return p
    for local, remote, _ in p.transfers:
        try:
            if direction == "push":
                if not local.exists():  # removed since it was listed
                    continue
                with local.open("rb") as src, fs.open_output_stream(remote) as out:
                    shutil.copyfileobj(src, out, 1 << 20)
            else:
                # Written next to its target and renamed, so an interrupted download leaves no half file.
                part = local.with_name(local.name + ".part")
                part.parent.mkdir(parents=True, exist_ok=True)
                with fs.open_input_stream(remote) as src, part.open("wb") as target:
                    shutil.copyfileobj(src, target, 1 << 20)
                part.replace(local)
        except OSError as exc:
            raise StorageError(f"{direction} {remote}: {_reason(exc)}") from exc
    return p


def cleanup(days: int, s: Settings, delete: bool = False, fs: pafs.FileSystem | None = None) -> list[str]:
    """Copies older than ``days`` whose local file is gone; deleted only with ``delete``."""
    if days < 1:
        return []
    fs = fs or filesystem(s)
    limit = datetime.now(UTC) - timedelta(days=days)
    old: list[str] = []
    for area in AREAS:
        prefix, local = f"{s.s3_bucket}/copy/{area}", _local(local_root(area, s))
        try:
            old += [f.path for k, f in _remote(fs, prefix).items() if k not in local and f.mtime and f.mtime < limit]
        except OSError as exc:
            raise StorageError(f"listing {prefix}: {_reason(exc)}") from exc
    for path in old if delete else []:
        try:
            fs.delete_file(path)
        except OSError as exc:
            raise StorageError(f"deleting {path}: {_reason(exc)}") from exc
    return old


def main() -> int:
    p = argparse.ArgumentParser(prog="python -m nexusflow.objectstore")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init")
    sub.add_parser("status")
    for name in ("push", "pull"):
        c = sub.add_parser(name)
        c.add_argument("areas", nargs="*", help=f"default: all of {', '.join(AREAS)}")
        c.add_argument("--dry-run", action="store_true")
    c = sub.add_parser("cleanup")
    c.add_argument("--days", type=int, default=None, help="default: S3_RETENTION_DAYS")
    c.add_argument("--yes", action="store_true", help="delete; without it the files are only counted")
    args = p.parse_args()
    s = get_settings()
    try:
        if args.cmd == "init":
            print(f"bucket {s.s3_bucket}: {'created' if init_when_ready(s) else 'already there'}")
        elif args.cmd == "status":
            probe(s)
            print(f"{s.s3_endpoint_url} bucket {s.s3_bucket}: write, read and delete work")
            for part in ("lake", *(f"copy/{a}" for a in AREAS)):
                files = _remote(filesystem(s), f"{s.s3_bucket}/{part}")
                print(f"  {part:<16} {len(files):>6} files {sum(f.size for f in files.values()) / 2**20:>9.1f} MB")
        elif args.cmd == "cleanup":
            days = s.s3_retention_days if args.days is None else args.days
            if days < 1:
                print("no retention set (S3_RETENTION_DAYS or --days): nothing to clean up")
                return 0
            old = cleanup(days, s, delete=args.yes)
            print(f"{'deleted' if args.yes else 'would delete (add --yes)'}: {len(old)} copies older than {days} days")
        else:
            sync(args.cmd, args.areas or list(AREAS), s, args.dry_run)
    except StorageError as exc:
        print(f"object storage: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
