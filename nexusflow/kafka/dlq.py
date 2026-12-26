"""Dead-letter queue record format, shared by the producer, consumers and the Spark job."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from nexusflow.events.validation import format_timestamp


def dlq_record(
    *,
    original: Any,
    errors: list[str],
    stage: str,
    source_topic: str | None = None,
    partition: int | None = None,
    offset: int | None = None,
) -> bytes:
    """Serialize a dead-letter record. ``original`` is kept verbatim (decoded text when it is not JSON)."""
    if isinstance(original, bytes):
        try:
            original = json.loads(original)
        except (UnicodeDecodeError, json.JSONDecodeError):
            original = original.decode("utf-8", errors="replace")
    return json.dumps(
        {
            "original": original,
            "errors": errors,
            "stage": stage,
            "source_topic": source_topic,
            "source_partition": partition,
            "source_offset": offset,
            "failed_at": format_timestamp(datetime.now(UTC)),
        },
        default=str,
    ).encode()


def dlq_headers(stage: str, errors: list[str], source_topic: str | None) -> list[tuple[str, bytes]]:
    return [
        ("dlq.stage", stage.encode()),
        ("dlq.error", (errors[0] if errors else "")[:500].encode()),
        ("dlq.source_topic", (source_topic or "").encode()),
    ]
