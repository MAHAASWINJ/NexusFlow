"""Copies in object storage, on a local directory that stands in for the server (buckets are its folders).

The same operations against a real SeaweedFS server: scripts/verify_infrastructure.py.
"""

from __future__ import annotations

import os
import time

import pytest
from pyarrow import fs as pafs

from nexusflow import objectstore
from nexusflow.config import Settings

BASE = {"postgres_password": "x", "jwt_secret": "test-secret-value", "_env_file": None}


@pytest.fixture
def s(tmp_path):
    settings = Settings(**BASE, NEXUSFLOW_DATA_DIR=tmp_path / "data")
    gold = settings.lake_root / "gold" / "metrics_1min"
    gold.mkdir(parents=True)
    for i, size in enumerate((10, 20, 30)):
        (gold / f"part-{i}.parquet").write_bytes(b"a" * size)
    (gold / ".part-0.parquet.crc").write_bytes(b"crc")  # Hadoop checksum files are skipped
    (gold / "_temporary").mkdir()
    (gold / "_temporary" / "part-9.parquet").write_bytes(b"unfinished")
    return settings


@pytest.fixture
def store(tmp_path):
    (tmp_path / "server").mkdir()
    return pafs.SubTreeFileSystem(str(tmp_path / "server"), pafs.LocalFileSystem())


@pytest.fixture
def copies(tmp_path):
    folder = tmp_path / "server" / "nexusflow" / "copy" / "gold" / "metrics_1min"
    folder.mkdir(parents=True)
    return folder


def names(plan):
    return [remote.rsplit("/", 1)[-1] for _, remote, _ in plan.transfers]


def test_init_creates_the_bucket_once(s, store):
    assert objectstore.init(s, store) is True
    assert objectstore.init(s, store) is False
    objectstore.probe(s, store)


def test_a_missing_bucket_is_an_error_with_the_way_out(s, store):
    with pytest.raises(objectstore.StorageError, match="objectstore init"):
        objectstore.probe(s, store)


def test_push_transfers_only_new_or_changed_files(s, store, copies):
    (copies / "part-0.parquet").write_bytes(b"a" * 10)  # unchanged
    (copies / "part-1.parquet").write_bytes(b"b" * 99)  # another size
    p = objectstore.plan("push", ["gold"], s, store)
    assert names(p) == ["part-1.parquet", "part-2.parquet"]
    assert (p.unchanged, p.bytes) == (1, 50)


def test_dry_run_transfers_nothing(s, store, copies):
    objectstore.sync("push", ["gold"], s, dry_run=True, fs=store)
    assert list(copies.iterdir()) == []


def test_push_then_pull_restores_a_lost_file(s, store, copies):
    models = s.mlflow_artifact_root / "edits" / "run" / "model"
    models.mkdir(parents=True)
    (models / "model.skops").write_bytes(b"weights")
    for folder in ("models/edits/run/model", "bronze", "silver", "quarantine"):
        store.create_dir(f"nexusflow/copy/{folder}", recursive=True)
    objectstore.sync("push", list(objectstore.AREAS), s, fs=store)
    assert not objectstore.sync("push", list(objectstore.AREAS), s, fs=store).transfers  # nothing left to do
    (models / "model.skops").unlink()
    p = objectstore.sync("pull", ["models"], s, fs=store)
    assert names(p) == ["model.skops"] and (models / "model.skops").read_bytes() == b"weights"
    assert not list(s.data_dir.rglob("*.part"))


def test_an_interrupted_download_leaves_no_half_file(s, store, copies, monkeypatch):
    (copies / "part-9.parquet").write_bytes(b"c" * 7)

    def broken(*_args):
        raise OSError("connection reset")

    monkeypatch.setattr(objectstore.shutil, "copyfileobj", broken)
    with pytest.raises(objectstore.StorageError, match="connection reset"):
        objectstore.sync("pull", ["gold"], s, fs=store)
    assert not (s.lake_root / "gold" / "metrics_1min" / "part-9.parquet").exists()


def test_cleanup_only_removes_old_copies_whose_local_file_is_gone(s, store, copies):
    old = time.time() - 40 * 86400
    for name in ("part-0.parquet", "gone-old.parquet", "gone-new.parquet"):
        (copies / name).write_bytes(b"x")
    for name in ("part-0.parquet", "gone-old.parquet"):
        os.utime(copies / name, (old, old))
    assert objectstore.cleanup(0, s, delete=True, fs=store) == []  # no retention set
    listed = objectstore.cleanup(30, s, fs=store)
    assert [p.rsplit("/", 1)[-1] for p in listed] == ["gone-old.parquet"]
    assert (copies / "gone-old.parquet").exists()  # only listed
    objectstore.cleanup(30, s, delete=True, fs=store)
    assert sorted(p.name for p in copies.iterdir()) == ["gone-new.parquet", "part-0.parquet"]


def test_unknown_area_and_missing_credentials_are_refused(s, store):
    with pytest.raises(objectstore.StorageError, match="unknown area"):
        objectstore.plan("push", ["platinum"], s, store)
    with pytest.raises(objectstore.StorageError, match="S3_ACCESS_KEY"):
        objectstore.filesystem(s)
