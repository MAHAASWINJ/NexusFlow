"""Streaming recovery: a hard-killed Spark job must neither lose nor duplicate records after restart.

Requires the Compose services *and* the streaming profile:
    docker compose --profile streaming up -d
"""
from __future__ import annotations

import json
import random
import subprocess
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from nexusflow.config import get_settings
from nexusflow.events.generator import EventGenerator, GeneratorConfig
from nexusflow.events.schema import Topics
from nexusflow.events.validation import validate
from nexusflow.kafka.producer import EventProducer
from nexusflow.lake import read_directory, read_table

pytestmark = [pytest.mark.integration, pytest.mark.streaming]
ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "--profile", "streaming"]


def compose(*args: str, timeout: int = 300) -> str:
    return subprocess.run([*COMPOSE, *args], cwd=ROOT, capture_output=True, text=True, timeout=timeout,
                          check=True).stdout


def spark_running() -> bool:
    try:
        return "running" in compose("ps", "--format", "{{.State}}", "spark-streaming", timeout=60)
    except (subprocess.SubprocessError, FileNotFoundError):
        return False


def publish_burst(n: int, seed: int) -> list:
    """Publish ``n`` generated events (with faults) whose delivery times are all in the past."""
    start = datetime.now(UTC) - timedelta(hours=1)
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
    if not spark_running():
        pytest.skip("streaming profile is not running (docker compose --profile streaming up -d)")
    seed = random.randint(10_000, 10_000_000)
    sent = publish_burst(12_000, seed)
    sent_ids = Counter(e.value.get("event_id") for e in sent)
    results = [validate(e.value) for e in sent]
    valid_unique = {r.record["event_id"] for r in results if r.ok}
    n_invalid = sum(not r.ok for r in results)
    assert n_invalid > 0 and any(c > 1 for c in sent_ids.values())  # the burst really contains bad data

    # Kill while the burst is being processed (Spark triggers every 30 s and needs tens of seconds per batch).
    time.sleep(35)
    compose("kill", "spark-streaming")
    killed_at = time.monotonic()
    compose("start", "spark-streaming")

    deadline = time.monotonic() + 900
    silver_ids: Counter = Counter()
    while time.monotonic() < deadline:
        time.sleep(20)
        silver = read_table("silver", "events", columns=["event_id"])
        silver_ids = Counter(i for i in silver.column("event_id").to_pylist() if i in valid_unique)
        if len(silver_ids) == len(valid_unique):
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
    invalid_ids = Counter(e.value.get("event_id") for e, r in zip(sent, results, strict=True) if not r.ok)
    quarantined: Counter = Counter()
    for v in read_directory("quarantine", "events", columns=["raw_value"]).column("raw_value").to_pylist():
        try:
            event_id = json.loads(v).get("event_id")
        except (ValueError, AttributeError):
            continue
        if event_id in invalid_ids:
            quarantined[event_id] += 1
    assert quarantined == invalid_ids
