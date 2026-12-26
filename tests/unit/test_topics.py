"""Topic creation: replication settings reach the broker, and impossible settings are refused."""

from __future__ import annotations

from concurrent.futures import Future
from types import SimpleNamespace
from typing import ClassVar

import pytest

from nexusflow.events.schema import Topics
from nexusflow.kafka import topics


class FakeAdmin:
    created: ClassVar[list] = []

    def __init__(self, conf):
        self.conf = conf

    def list_topics(self, timeout):
        return SimpleNamespace(topics={Topics.DLQ: None})  # already exists: left alone

    def create_topics(self, new):
        FakeAdmin.created = new
        out = {}
        for t in new:
            f: Future = Future()
            f.set_result(None)
            out[t.topic] = f
        return out


@pytest.fixture(autouse=True)
def fake_admin(monkeypatch):
    FakeAdmin.created = []
    monkeypatch.setattr(topics, "AdminClient", FakeAdmin)


def test_creates_missing_topics_with_the_requested_replication():
    created = topics.ensure_topics("x:1", partitions=4, replication_factor=3, min_insync_replicas=2)
    assert Topics.DLQ not in created and Topics.ACTIVITY in created
    by_name = {t.topic: t for t in FakeAdmin.created}
    activity = by_name[Topics.ACTIVITY]
    assert activity.num_partitions == 4 and activity.replication_factor == 3
    assert activity.config["min.insync.replicas"] == "2"
    assert by_name[Topics.LABELS].num_partitions == 3  # fixed size for the low-volume topics


def test_defaults_come_from_settings():
    topics.ensure_topics("x:1")
    assert {t.replication_factor for t in FakeAdmin.created} == {1}


def test_min_insync_above_replication_is_refused():
    with pytest.raises(ValueError, match="replication factor"):
        topics.ensure_topics("x:1", replication_factor=1, min_insync_replicas=2)
    assert FakeAdmin.created == []
