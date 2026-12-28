"""The producer while Kafka is unreachable, against librdkafka itself."""

from __future__ import annotations

import subprocess
import sys

from nexusflow.config import ROOT
from nexusflow.events.schema import Topics
from nexusflow.kafka.producer import EventProducer

OUTAGE = """
from nexusflow.kafka.producer import EventProducer
p = EventProducer("127.0.0.1:9", extra_config={"delivery.timeout.ms": 500, "linger.ms": 5, "log_level": 0})
for i in range(20):
    p.send("some.topic", "k", {"i": i})
assert p.flush(2.5) >= 20  # not even the dead-letter topic took them
assert p.stats["delivery_failed"] >= 20, p.stats
print("alive")
"""


def test_a_lasting_outage_does_not_crash_the_process():
    # In a process of its own: polling from a delivery callback ended it with an access violation.
    r = subprocess.run([sys.executable, "-c", OUTAGE], cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0 and "alive" in r.stdout, r.stderr[-500:]


def test_a_failed_record_is_dead_lettered_after_the_callback(monkeypatch):
    p = EventProducer("127.0.0.1:9", extra_config={"log_level": 0})
    sent = []

    class Message:
        def topic(self):
            return "some.topic"

        def key(self):
            return b"k"

        def value(self):
            return b"{}"

    class Error:
        def str(self):
            return "timed out"

    monkeypatch.setattr(p, "_enqueue", lambda topic, *rest: sent.append(topic))
    p._on_delivery(Error(), Message())
    assert sent == [] and len(p._failed) == 1  # nothing is sent from inside the callback
    p.poll()
    assert sent == [Topics.DLQ] and not p._failed
