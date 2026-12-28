"""Keep log files bounded: rotate the services' logs in data/run and delete old ones.

    python -m nexusflow.housekeeping

Runs on every `stack up` and hourly as a Prefect flow. A service keeps its log file open, and Windows does not let
an open file be renamed, so a large log is copied to ``<name>.log.1`` and then emptied in place. That is safe because
``open_log`` gives services a handle that can only append. Lines written between the copy and the truncation (a few
milliseconds) can be lost, as with logrotate's ``copytruncate``.
"""

from __future__ import annotations

import os
import shutil
import sys
import time
from pathlib import Path
from typing import BinaryIO

from nexusflow.config import Settings, get_settings


def open_log(path: Path) -> BinaryIO:
    """Open a log for a child process so that every write goes to the current end of the file."""
    if sys.platform != "win32":
        return path.open("ab", buffering=0)  # O_APPEND, which children inherit; written at once, as below
    # Python's "ab" on Windows only seeks to the end in this process; a child would keep writing at its old
    # position after a truncation, leaving a hole. A handle with nothing but the append right has no position.
    import ctypes
    import msvcrt
    from ctypes import wintypes

    append, synchronize, share_all, open_always, normal = 0x0004, 0x00100000, 0x7, 4, 0x80
    create = ctypes.WinDLL("kernel32", use_last_error=True).CreateFileW
    create.restype = wintypes.HANDLE
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD,
                       wintypes.DWORD, wintypes.HANDLE]  # fmt: skip
    handle = create(str(path), append | synchronize, share_all, None, open_always, normal, None)
    if handle is None or handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    return os.fdopen(msvcrt.open_osfhandle(handle, os.O_APPEND), "ab", buffering=0)


def rotated(log: Path, n: int) -> Path:
    return log.with_name(f"{log.name}.{n}")


def rotate(log: Path, max_bytes: int, keep: int) -> bool:
    if not log.exists() or log.stat().st_size <= max_bytes:
        return False
    rotated(log, keep).unlink(missing_ok=True)
    for n in range(keep - 1, 0, -1):
        if rotated(log, n).exists():
            rotated(log, n).replace(rotated(log, n + 1))
    if keep:
        shutil.copyfile(log, rotated(log, 1))
    os.truncate(log, 0)
    return True


def run(s: Settings | None = None) -> dict[str, list[str]]:
    s = s or get_settings()
    logs = s.data_dir / "run"
    done: dict[str, list[str]] = {"rotated": [], "deleted": []}
    for log in sorted(logs.glob("*.log")):
        # PostgreSQL's log is opened by pg_ctl, not by open_log: rotate it only while the server is stopped.
        if log.stem == "postgres" and (s.data_dir / "postgres" / "postmaster.pid").exists():
            continue
        if rotate(log, s.log_max_mb * 2**20, s.log_keep_files):
            done["rotated"].append(log.name)
    limit = time.time() - s.log_retention_days * 86400
    # Kafka starts a new file every hour and never deletes one: server.log.2026-12-27-14
    old = [*logs.glob("*.log.[0-9]*"), *(logs / "kafka-logs").glob("*.log.*")]
    old += (s.data_dir / "cluster").glob("kafka-*/server-logs/*.log.*")
    for file in old:
        try:
            if file.stat().st_mtime < limit:
                file.unlink()
                done["deleted"].append(file.name)
        except OSError:  # already gone, or still open in another program
            continue
    return done


if __name__ == "__main__":
    print(run())
