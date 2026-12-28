"""Shipping log files to Loki: positions, rotation, outages and redaction."""

from __future__ import annotations

import json

import pytest

from nexusflow.housekeeping import rotate
from nexusflow.monitoring import log_shipper
from nexusflow.monitoring.log_shipper import Shipper, level_of, redact


@pytest.fixture
def shipped(monkeypatch):
    """Lines Loki accepted; ``down`` simulates an outage."""

    class Loki(list):
        down = False

    loki = Loki()

    class Answer:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

    def urlopen(request, timeout):
        if loki.down:
            raise OSError("connection refused")
        for stream in json.loads(request.data)["streams"]:
            loki.extend((stream["stream"]["service"], stream["stream"]["level"], v[1]) for v in stream["values"])
        return Answer()

    monkeypatch.setattr(log_shipper.urllib.request, "urlopen", urlopen)
    return loki


def shipper(tmp_path):
    return Shipper(tmp_path, "http://loki", tmp_path / "state.json")


def test_only_new_complete_lines_are_sent_and_a_restart_repeats_nothing(tmp_path, shipped):
    log = tmp_path / "api.log"
    log.write_bytes(b"2026 INFO one\n2026 ERROR two\nhalf a li")
    shipper(tmp_path).round()
    assert shipped == [("api", "info", "2026 INFO one"), ("api", "error", "2026 ERROR two")]
    with log.open("ab") as f:
        f.write(b"ne\n")
    shipper(tmp_path).round()  # a new process, continuing from the state file
    assert [x[2] for x in shipped[2:]] == ["half a line"]


def test_an_outage_loses_nothing(tmp_path, shipped):
    log = tmp_path / "api.log"
    log.write_bytes(b"one\n")
    s = shipper(tmp_path)
    shipped.down = True
    with pytest.raises(OSError):
        s.round()
    with log.open("ab") as f:
        f.write(b"two\n")
    shipped.down = False
    s.round()
    assert [x[2] for x in shipped] == ["one", "two"]


def test_lines_written_before_a_rotation_are_still_sent(tmp_path, shipped):
    log = tmp_path / "api.log"
    log.write_bytes(b"one\n")
    s = shipper(tmp_path)
    s.round()
    with log.open("ab") as f:
        f.write(b"two\n")
    assert rotate(log, 1, 2)
    with log.open("ab") as f:
        f.write(b"3\n")
    s.round()
    s.round()
    assert [x[2] for x in shipped] == ["one", "two", "3"]


def test_the_past_of_a_large_file_is_not_sent(tmp_path, shipped):
    (tmp_path / "kafka.log").write_bytes(b"".join(b"line %d\n" % n for n in range(20_000)))
    shipper(tmp_path).round()
    assert 1000 < len(shipped) < 10_000
    assert shipped[0][2].startswith("line ") and shipped[-1][2] == "line 19999"


def test_levels_and_credentials():
    assert level_of("2026-12-28 WARN Shell: x") == "warning" and level_of("java.lang.Exception") == "unknown"
    for line, hidden in (
        ("password=hunter2 user=a", "hunter2"),
        ("Authorization: Bearer abc.def", "abc.def"),
        ("postgresql://nexusflow:s3cret@127.0.0.1/db", "s3cret"),
        ('{"client_secret": "shpss_1"}', "shpss_1"),
    ):
        assert hidden not in redact(line) and "***" in redact(line)
    assert redact("GET /api/v1/monitoring 200 OK") == "GET /api/v1/monitoring 200 OK"
