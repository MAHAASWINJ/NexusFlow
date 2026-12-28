"""Log rotation while a service keeps writing."""

from __future__ import annotations

import os
import subprocess
import sys
import time

from nexusflow import housekeeping
from nexusflow.config import Settings

BASE = {"postgres_password": "x", "jwt_secret": "test-secret-value", "_env_file": None}


def test_a_running_child_keeps_logging_after_rotation(tmp_path):
    log = tmp_path / "svc.log"
    code = "import sys\nfor line in sys.stdin: print('written', line.strip(), flush=True)"
    with housekeeping.open_log(log) as out:
        child = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=out, text=True)
    assert child.stdin

    def write(n: int) -> None:
        child.stdin.write(f"{n}\n")
        child.stdin.flush()
        for _ in range(200):
            if f"written {n}" in log.read_text():
                return
            time.sleep(0.05)
        raise AssertionError(f"line {n} never arrived")

    try:
        write(1)
        assert housekeeping.rotate(log, max_bytes=1, keep=2)
        write(2)
        assert log.read_bytes().split() == [b"written", b"2"]  # at the start of the file: no hole of zero bytes
        assert housekeeping.rotate(log, max_bytes=1, keep=2)
        write(3)
    finally:
        child.stdin.close()
        child.wait(timeout=20)
    assert "written 2" in (tmp_path / "svc.log.1").read_text()
    assert "written 1" in (tmp_path / "svc.log.2").read_text()


def test_small_logs_stay_and_only_so_many_old_ones_are_kept(tmp_path):
    log = tmp_path / "svc.log"
    log.write_text("x" * 10)
    assert not housekeeping.rotate(log, max_bytes=10, keep=2)
    for n in range(4):
        log.write_text(f"{n}" * 11)
        assert housekeeping.rotate(log, max_bytes=10, keep=2)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["svc.log", "svc.log.1", "svc.log.2"]
    assert (tmp_path / "svc.log.1").read_text() == "3" * 11


def test_run_deletes_old_rotated_files_and_leaves_a_running_postgres_alone(tmp_path):
    s = Settings(**BASE, NEXUSFLOW_DATA_DIR=tmp_path, log_max_mb=1, log_retention_days=7)
    run = tmp_path / "run"
    (run / "kafka-logs").mkdir(parents=True)
    (tmp_path / "postgres").mkdir()
    (tmp_path / "postgres" / "postmaster.pid").write_text("1")
    for name in ("postgres.log", "api.log"):
        (run / name).write_bytes(b"x" * (2**20 + 1))
    old, new = run / "kafka-logs" / "server.log.2026-01-01-00", run / "kafka-logs" / "server.log.2026-12-01-00"
    current = run / "kafka-logs" / "server.log"
    for f in (old, new, current):
        f.write_text("x")
    past = time.time() - 8 * 86400
    os.utime(old, (past, past))
    os.utime(current, (past, past))
    assert housekeeping.run(s) == {"rotated": ["api.log"], "deleted": [old.name]}
    assert (run / "postgres.log").stat().st_size > 2**20 and new.exists() and current.exists()


def test_lines_are_in_the_file_at_once_on_every_system(tmp_path, monkeypatch):
    for system in ("linux", "darwin", sys.platform):
        monkeypatch.setattr(housekeeping.sys, "platform", system)
        path = tmp_path / f"{system}.log"
        with housekeeping.open_log(path) as out:
            out.write(b"one\n")
            assert path.read_bytes() == b"one\n"
