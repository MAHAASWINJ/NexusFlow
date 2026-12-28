"""Worker that sends the services' log files (data/run/*.log) to Loki.

    python -m nexusflow.stack up logs        # Loki and this worker

Reads only what is new since the last accepted push and records its position after every push, so a restart or an
unreachable Loki neither loses nor (beyond the last batch) repeats lines. Lines of a file that was rotated in the
meantime are read from ``<name>.log.1``. Metrics and health: http://127.0.0.1:18020/metrics.
"""

from __future__ import annotations

import json
import logging
import re
import signal
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from prometheus_client import Counter, Gauge, start_http_server

from nexusflow import logs
from nexusflow.config import get_settings
from nexusflow.housekeeping import rotated

log = logging.getLogger("nexusflow.log_shipper")
PORT = 18020
BATCH_BYTES = 512 * 1024  # Loki accepts requests of up to 4 MB
FIRST_READ_BYTES = 64 * 1024  # of a file seen for the first time; the older past is not sent
MAX_LINE = 16_000
LEVEL = re.compile(r"\b(CRITICAL|FATAL|ERROR|WARNING|WARN|INFO|DEBUG)\b")
# Credentials should never be logged; should a library do it anyway, they are not stored a second time in Loki.
SECRET = re.compile(r"(?i)((?:password|passwd|secret|token|api[_-]?key|authorization)[\"']?\s*[=:]\s*[\"']?"
                    r"(?:bearer\s+)?)[^\s\"',;&]+|(://[^:/\s]+:)[^@/\s]+(?=@)")  # fmt: skip

LINES = Counter("nexusflow_log_lines_shipped_total", "Log lines accepted by Loki", ["service"])
FAILURES = Counter("nexusflow_log_push_failures_total", "Pushes that Loki did not accept")
LAST = Gauge("nexusflow_log_shipper_last_success_timestamp_seconds", "Time of the last completed round")


def level_of(line: str) -> str:
    m = LEVEL.search(line[:200])
    found = m.group(1).lower() if m else "unknown"
    return {"warn": "warning", "fatal": "critical"}.get(found, found)


def redact(line: str) -> str:
    return SECRET.sub(lambda m: (m.group(1) or m.group(2)) + "***", line)


class Shipper:
    def __init__(self, directory: Path, url: str, state: Path) -> None:
        self.directory, self.url, self.state = directory, url.rstrip("/") + "/loki/api/v1/push", state
        self.offsets: dict[str, int] = json.loads(state.read_text()) if state.exists() else {}
        self._last_ns = 0

    def _save(self) -> None:
        part = self.state.with_suffix(".part")
        part.write_text(json.dumps(self.offsets))
        part.replace(self.state)

    def _push(self, service: str, lines: list[str]) -> None:
        streams: dict[str, list[list[str]]] = {}
        for line in lines:
            self._last_ns = max(time.time_ns(), self._last_ns + 1)  # distinct, increasing: keeps the file's order
            streams.setdefault(level_of(line), []).append([str(self._last_ns), redact(line[:MAX_LINE])])
        body = {"streams": [{"stream": {"service": service, "level": lv}, "values": v} for lv, v in streams.items()]}
        request = urllib.request.Request(
            self.url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=15):
            LINES.labels(service).inc(len(lines))

    def _send_from(self, file: Path, service: str, offset: int, end_of_file: bool = False) -> int:
        """Send complete lines from ``offset``; returns the new offset."""
        with file.open("rb") as f:
            f.seek(offset)
            while chunk := f.read(BATCH_BYTES):
                complete = chunk if end_of_file and len(chunk) < BATCH_BYTES else chunk[: chunk.rfind(b"\n") + 1]
                if not complete:
                    if len(chunk) < BATCH_BYTES:
                        break  # a line still being written
                    complete = chunk  # one line larger than a batch
                text = complete.decode("utf-8", "replace").replace("\0", "")
                if lines := [x for x in text.splitlines() if x.strip()]:
                    self._push(service, lines)
                offset += len(complete)
                if not end_of_file:
                    self.offsets[file.name] = offset
                    self._save()
                f.seek(offset)
        return offset

    def round(self) -> None:
        """One pass over every log file. Raises OSError when Loki cannot be reached."""
        for file in sorted(self.directory.glob("*.log")):
            service, size = file.stem, file.stat().st_size
            if file.name not in self.offsets:
                self.offsets[file.name] = max(0, size - FIRST_READ_BYTES)
                if self.offsets[file.name]:  # start at a line, not inside one
                    with file.open("rb") as f:
                        f.seek(self.offsets[file.name])
                        self.offsets[file.name] += len(f.readline())
            if size < self.offsets[file.name]:  # rotated: first the rest of the old file
                previous = rotated(file, 1)
                if previous.exists() and previous.stat().st_size > self.offsets[file.name]:
                    self._send_from(previous, service, self.offsets[file.name], end_of_file=True)
                self.offsets[file.name] = 0
                self._save()
            self._send_from(file, service, self.offsets[file.name])
        LAST.set_to_current_time()


def main() -> None:
    logs.setup()
    s = get_settings()
    stop = threading.Event()
    for name in ("SIGTERM", "SIGINT", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: stop.set())
    start_http_server(PORT, addr="127.0.0.1")
    shipper = Shipper(s.data_dir / "run", s.loki_url, s.data_dir / "run" / "log-shipper.json")
    log.info("sending %s to %s", shipper.directory, s.loki_url)
    delay = 5.0
    while not stop.wait(delay):
        try:
            shipper.round()
            delay = 5.0
        except urllib.error.HTTPError as exc:
            FAILURES.inc()
            delay = min(delay * 2, 60)
            log.warning("Loki answered %s: %s; retrying in %.0f s", exc.code, exc.read()[:200], delay)
        except OSError as exc:
            FAILURES.inc()
            delay = min(delay * 2, 60)
            log.warning("Loki cannot be reached (%s); retrying in %.0f s", exc, delay)
    log.info("stopped")


if __name__ == "__main__":
    main()
