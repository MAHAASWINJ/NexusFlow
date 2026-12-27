"""Batch import of CSV, JSON or JSON-lines files that hold v3 event fields.

Columns named like event fields map directly; ``mapping`` renames others (``{"total": "amount"}``) and
``defaults`` fills constants such as ``event_type``. Unknown columns go to ``attributes``. Rows without an
``event_id`` get one from the file's content hash and row number, so importing a file twice changes nothing.
Bad rows are published too, and end up in quarantine with the reason.
"""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nexusflow.connectors.base import Batch, ConfigurationError, Record, event_id
from nexusflow.events.schema import CANONICAL_FIELDS, topic_for

FIELDS = set(CANONICAL_FIELDS) - {"ingestion_timestamp", "amount_usd", "attributes", "data_mode"}


class FileImport:
    mode = "batch"

    def __init__(self, path: Path, mapping: dict[str, str] | None = None, defaults: dict[str, Any] | None = None,
                 batch_size: int = 2000) -> None:  # fmt: skip
        if not path.is_file():
            raise ConfigurationError(f"file not found: {path}")
        if path.suffix.lower() not in (".csv", ".json", ".jsonl", ".ndjson"):
            raise ConfigurationError(f"unsupported file type {path.suffix!r}: use .csv, .json or .jsonl")
        unknown = set((mapping or {}).values()) - FIELDS
        if unknown:
            raise ConfigurationError(f"mapping targets are not event fields: {sorted(unknown)}")
        self.path, self.mapping, self.defaults, self.batch_size = path, mapping or {}, defaults or {}, batch_size
        h = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        self.digest = h.hexdigest()
        self.name = f"file:{path.name}"

    def _rows(self) -> Iterator[Any]:
        suffix = self.path.suffix.lower()
        with self.path.open(encoding="utf-8-sig", newline="") as f:
            if suffix == ".csv":
                yield from csv.DictReader(f)
            elif suffix == ".json":
                data = json.load(f)
                yield from data if isinstance(data, list) else [data]
            else:
                for line in f:
                    if line.strip():
                        try:
                            yield json.loads(line)
                        except ValueError as exc:
                            yield {"_unparseable": str(exc), "raw": line[:2000]}

    def event(self, row: Any, number: int) -> dict[str, Any]:
        ev: dict[str, Any] = {"schema_version": 3, "source": self.name, **self.defaults}
        if not isinstance(row, dict):
            return {**ev, "raw": str(row)[:2000]}
        extra = dict(row.get("attributes") or {}) if isinstance(row.get("attributes"), dict) else {}
        for col, value in row.items():
            if value in ("", None) or col in (None, "attributes"):
                continue
            target = self.mapping.get(col, col)
            if target not in FIELDS:
                extra[str(col)] = value
                continue
            if isinstance(value, str) and target in ("quantity", "schema_version"):  # CSV has only text
                value = int(value) if value.lstrip("-").isdigit() else value
            ev[target] = value
        if extra:
            ev["attributes"] = extra
        ev.setdefault("event_id", event_id("file", self.digest, number))
        return ev

    def check(self) -> dict[str, Any]:
        first = next(iter(self._rows()), None)
        return {"file": str(self.path), "sha256": self.digest, "first_event": self.event(first, 1) if first else None}

    def read(self, cursor: str | None) -> Iterator[Batch]:
        done = 0
        if cursor:
            saved = json.loads(cursor)
            done = saved["rows"] if saved.get("sha256") == self.digest else 0
        batch = Batch([])
        n = done
        for n, row in enumerate(self._rows(), 1):
            if n <= done:
                continue
            ev = self.event(row, n)
            key = str(ev.get("customer_id") or ev.get("event_id") or n)
            batch.records.append(Record(topic_for(str(ev.get("event_type"))), key, ev))
            batch.received += 1
            batch.last_event_at = datetime.now(UTC)
            if len(batch.records) >= self.batch_size:
                batch.cursor = json.dumps({"sha256": self.digest, "rows": n})
                yield batch
                batch = Batch([])
        if batch.records:
            batch.cursor = json.dumps({"sha256": self.digest, "rows": n})
            yield batch
