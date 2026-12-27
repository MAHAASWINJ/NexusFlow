"""Streaming recovery: a hard-killed Spark job must neither lose nor duplicate records after restart.

Requires the core services and the streaming job:
    python -m nexusflow.stack up core streaming
"""

from __future__ import annotations

import json
import random
import time
from collections import Counter
from datetime import UTC, datetime, timedelta

import psutil
import pytest

from nexusflow.config import get_settings
from nexusflow.events.generator import HOURLY_INTENSITY, EventGenerator, GeneratorConfig
from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate
from nexusflow.kafka.producer import EventProducer
from nexusflow.lake import read_directory, read_table
from nexusflow.stack import SERVICES

pytestmark = [pytest.mark.integration, pytest.mark.streaming]


def supervisor() -> psutil.Process | None:
    return SERVICES["spark-streaming"].process(get_settings())


def crash_spark_job() -> None:
    """Kill the Spark job (Python driver and JVM) without warning; its supervisor restarts it.

    Only the job's own process tree is killed. On Windows a venv's python.exe is a launcher that starts
    the real interpreter as a child, so "all children of the supervisor" would include the supervisor.
    """
    sup = supervisor()
    assert sup is not None
    jobs = [p for p in sup.children(recursive=True) if "streaming.jobs.stream_events" in " ".join(p.cmdline())]
    assert jobs, "the supervisor has no running Spark job"
    top = min(jobs, key=lambda p: p.create_time())
    tree = [top, *top.children(recursive=True)]
    for p in tree:
        p.kill()
    psutil.wait_procs(tree, timeout=30)


def canonical(value) -> str:
    """Record content without the producer's send-time stamp (added to every record on send)."""
    return json.dumps({k: v for k, v in value.items() if k != "ingestion_timestamp"}, sort_keys=True)


def serializable(value) -> bool:
    try:  # the producer dead-letters values JSON cannot encode (e.g. inf) before they reach Kafka
        json.dumps(value, allow_nan=False)
        return True
    except ValueError:
        return False


def quarantined_matching(wanted: Counter) -> Counter:
    found: Counter = Counter()
    for raw in read_directory("quarantine", "events", columns=["raw_value"]).column("raw_value").to_pylist():
        try:
            key = canonical(json.loads(raw))
        except (TypeError, ValueError):
            continue
        if key in wanted:
            found[key] += 1
    return found


def publish_burst(n: int, seed: int) -> list:
    """Publish ``n`` generated events (with faults) whose delivery times are all in the past."""
    # Far enough back that even the quietest simulated hours keep every event in the past (see publish.py).
    start = datetime.now(UTC) - timedelta(seconds=n / (20 * min(HOURLY_INTENSITY)))
    g = EventGenerator(GeneratorConfig(seed=seed, start=start, events_per_second=20))
    producer = EventProducer(get_settings().kafka_bootstrap, client_id="recovery-test")
    sent = []
    emissions = list(g.generate(n=n)) + [em for em in g.drain() if em.emit_at <= datetime.now(UTC)]
    for em in emissions:
        if em.topic == Topics.LABELS:
            continue
        producer.send(em.topic, em.key, em.value)
        sent.append(em)
    assert producer.flush(120) == 0
    return sent


def test_hard_kill_and_restart_neither_loses_nor_duplicates(tmp_path):
    if get_settings().data_mode != "synthetic":
        pytest.skip("publishes generated events: run it on a separate installation with DATA_MODE=synthetic")
    if supervisor() is None:
        pytest.skip("streaming job is not running (python -m nexusflow.stack up streaming)")
    seed = random.randint(10_000, 10_000_000)
    sent = publish_burst(12_000, seed)
    sent_ids = Counter(e.value.get("event_id") for e in sent)
    results = [validate(e.value) for e in sent]
    valid_unique = {r.record["event_id"] for r in results if r.ok}
    n_invalid = sum(not r.ok for r in results)
    assert n_invalid > 0 and any(c > 1 for c in sent_ids.values())  # the burst really contains bad data

    # Kill while the burst is being processed (Spark triggers every 30 s and needs tens of seconds per batch).
    time.sleep(35)
    crash_spark_job()
    killed_at = time.monotonic()

    # Invalid records are matched by their full content: a fault may have removed the event_id.
    invalid = Counter(
        canonical(e.value)
        for e, r in zip(sent, results, strict=True)
        if not r.ok and isinstance(e.value, dict) and serializable(e.value)
    )
    deadline = time.monotonic() + 900
    silver_ids: Counter = Counter()
    quarantined: Counter = Counter()
    while time.monotonic() < deadline:
        time.sleep(20)
        silver = read_table("silver", "events", columns=["event_id"])
        silver_ids = Counter(i for i in silver.column("event_id").to_pylist() if i in valid_unique)
        quarantined = quarantined_matching(invalid)
        if len(silver_ids) == len(valid_unique) and sum(quarantined.values()) >= sum(invalid.values()):
            break
    recovery_s = time.monotonic() - killed_at
    (tmp_path / "recovery.json").write_text(json.dumps({"seed": seed, "recovery_seconds": recovery_s}))

    # Silver: every unique valid event exactly once.
    assert set(silver_ids) == valid_unique, f"missing {len(valid_unique - set(silver_ids))} events after restart"
    assert max(silver_ids.values()) == 1, "an event appears twice in Silver"

    # Bronze: every published record exactly once (committed files only; the producer is idempotent).
    bronze = read_table("bronze", "events", columns=["value"])
    ours = Counter()
    for v in bronze.column("value").to_pylist():
        try:
            rec = json.loads(v)
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("event_id") in sent_ids:
            ours[rec["event_id"]] += 1
    assert ours == sent_ids

    # Quarantine: every invalid record exactly once (a retried batch overwrites its own directory).
    assert quarantined == invalid
