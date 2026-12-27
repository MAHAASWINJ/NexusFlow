"""Pipeline-stage health: only what was measured counts as healthy."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi import HTTPException

from nexusflow.api.routes import monitoring


def test_lag_counts_unread_records_including_topics_never_read():
    ends = {"wiki.edits": [10, 5], "ecommerce.activity": [3]}
    assert monitoring.spark_lag(ends, {"wiki.edits": {"0": 7, "1": 5}}) == 6


@pytest.mark.parametrize(
    ("read", "age_minutes", "status"),
    [("{}", 1, "ok"), ("{}", 9, "fail"), ('{"wiki.edits": {"0": 4}}', 9, "ok")],  # idle is fine, waiting is not
)
def test_a_stalled_streaming_job_is_a_failure(monkeypatch, read, age_minutes, status):
    at = datetime.now(UTC) - timedelta(minutes=age_minutes)
    monkeypatch.setattr(monitoring, "kafka", lambda: {"topics": [{"topic": "wiki.edits", "end_offsets": [4]}]})
    monkeypatch.setattr(monitoring.db, "rows", lambda *_: [])
    monkeypatch.setattr(monitoring.db, "one", lambda *_: {"recorded_at": at, "read": read})
    assert monitoring._spark_state()["status"] == status


def test_an_unreachable_stage_is_reported_and_does_not_hide_the_others(monkeypatch):
    def down():
        raise HTTPException(503, "Kafka unreachable: timeout")

    monkeypatch.setattr(monitoring, "kafka", down)
    monkeypatch.setattr(monitoring.db, "rows", lambda *_: [])
    monkeypatch.setattr(monitoring.db, "one", lambda *_: None)
    monkeypatch.setattr(monitoring, "_mlflow_state", lambda: {"status": "ok", "detail": "", "at": None})
    states = {c["component"]: c for c in monitoring.components()}
    assert states["Kafka"]["status"] == "fail" and "timeout" in states["Kafka"]["detail"]
    assert states["Spark streaming"]["status"] == "unknown"
    assert states["Feast online store"]["status"] == "unknown"
    assert states["API"]["status"] == "ok"
