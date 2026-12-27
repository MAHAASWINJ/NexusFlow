"""The API's in-memory live feed: what it does with real connector output, broken records and a dead thread."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from nexusflow.api.live import LiveFeed, edit_in
from nexusflow.api.scoring import EditIn
from nexusflow.connectors.wikimedia import edit_event
from nexusflow.events.schema import Topics


def edit(**over) -> bytes:
    kw = {
        "wiki": "enwiki", "rev": 7, "at": datetime.now(UTC).isoformat(), "source": "wikimedia-eventstreams",
        "title": "Kafka", "namespace": 0,
        "user": "Example", "bot": False, "minor": True, "old_len": 10, "new_len": 25, "comment": "/* History */ typo",
        "is_new": False, "salt": "s",
    } | over  # fmt: skip
    return json.dumps({**edit_event(**kw).value, "data_mode": "live"}).encode()


def test_live_edits_are_counted_shown_and_queued_for_scoring():
    feed = LiveFeed()
    feed._handle(Topics.EDITS, edit())
    feed._handle(Topics.EDITS, edit(wiki="dewiki", rev=8))  # the model covers English articles only
    assert feed.totals["mode_live"] == 2
    assert [e["wiki"] for e in feed.events] == ["enwiki", "dewiki"]
    assert len(feed.edits) == 1
    request = EditIn(**edit_in(feed.edits[0]))
    assert request.edit_id == "enwiki:7" and request.page_id == "enwiki:Kafka"
    assert (request.is_minor, request.is_new_page, request.is_section_edit) == (True, False, True)
    assert (request.old_len, request.new_len) == (10, 25)


def test_a_backfill_does_not_push_live_events_out_of_view():
    feed = LiveFeed()
    for rev in range(3):
        feed._handle(Topics.EDITS, edit(rev=rev))
    for rev in range(100, 1300):
        feed._handle(Topics.EDITS, json.dumps({**json.loads(edit(rev=rev)), "data_mode": "batch"}).encode())
    recent = feed.snapshot()["recent_events"]
    assert len(recent) == 50
    assert [e["order_id"] for e in recent if e["data_mode"] == "live"] == ["enwiki:2", "enwiki:1", "enwiki:0"]


def test_unusable_records_are_counted_as_invalid():
    feed = LiveFeed()
    for raw in (None, b"not json", b"[]", b'{"event_type": "page_edit", "attributes": "text"}'):
        feed._handle(Topics.EDITS, raw)
    assert feed.totals["invalid"] == 4 and not feed.events


def test_a_feed_whose_thread_ended_is_not_healthy():
    feed = LiveFeed()
    feed.connected = True
    assert not feed.healthy
