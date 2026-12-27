"""Bronze-to-Silver reconciliation: every record is in Silver, in quarantine, still in progress, or reported lost."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest

from nexusflow.kafka import reconcile

T0 = datetime(2026, 12, 27, 8, tzinfo=UTC)
TOPIC = "ecommerce.transactions"


def bronze(*rows: tuple[int, str, int]) -> pa.Table:
    """(offset, value, minutes after T0)"""
    return pa.table(
        {
            "value": [v for _, v, _ in rows],
            "key": ["k"] * len(rows),
            "topic": [TOPIC] * len(rows),
            "partition": pa.array([0] * len(rows), pa.int32()),
            "offset": [o for o, _, _ in rows],
            "kafka_ts": [T0 + timedelta(minutes=m) for *_, m in rows],
        }
    )


def ev(ident: str) -> str:
    return json.dumps({"event_id": ident, "event_type": "order_created"})


@pytest.fixture
def lake(monkeypatch):
    def install(b: pa.Table, silver: list[tuple[str, int]], rejected: list[int]):
        s = pa.table({"event_id": [i for i, _ in silver], "kafka_ts": [T0 + timedelta(minutes=m) for _, m in silver]})
        q = pa.table(
            {
                "source_topic": [TOPIC] * len(rejected),
                "source_partition": pa.array([0] * len(rejected), pa.int32()),
                "source_offset": pa.array(rejected, pa.int64()),
            }
        )
        monkeypatch.setattr(reconcile.lake, "read_table", lambda layer, *_, **__: s if layer == "silver" else b)
        monkeypatch.setattr(reconcile.lake, "read_directory", lambda *_, **__: q)

    return install


def test_every_record_is_accounted_for(lake):
    rows = bronze((0, ev("a"), 0), (1, ev("a"), 1), (2, "not json", 2), (3, ev("b"), 5), (4, ev("c"), 9))
    lake(rows, [("a", 0), ("b", 5)], [2])
    report, missing = reconcile.find_missing()
    assert (report.bronze, report.in_silver, report.in_quarantine, report.in_progress) == (5, 3, 1, 1)
    assert report.lost == 0 and missing.num_rows == 0


def test_a_lost_record_is_found_and_republished_once_unchanged(lake, monkeypatch):
    lost = ev("lost")
    lake(bronze((0, ev("a"), 0), (1, lost, 1), (2, lost, 2), (3, ev("b"), 5)), [("a", 0), ("b", 5)], [])
    sent = []

    class Producer:
        def __init__(self, *_, **__):
            self.stats = {"delivery_failed": 0}

        def send_raw(self, topic, key, value):
            sent.append((topic, key, value))

        def flush(self):
            return 0

    monkeypatch.setattr("nexusflow.kafka.producer.EventProducer", Producer)
    report = reconcile.reconcile()
    assert report.missing == {TOPIC: 1} and not sent  # reporting changes nothing
    assert reconcile.reconcile(repair=True).republished == 1
    assert sent == [(TOPIC, b"k", lost.encode())]
