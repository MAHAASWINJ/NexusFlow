"""End-to-end latency on the running platform: producer -> Kafka -> committed Silver.

    python benchmarks/latency.py --rate 20 --seconds 120

Publishes clean generated events to the live topics at a steady rate, then polls Silver's commit log once
a second and records when each probe event first becomes readable (``nexusflow.lake.read_table``
semantics: only committed micro-batches count). Stages per event:

  end to end         visible_at - ingestion_ts    (producer send stamp to readable in committed Silver)

``kafka_ts`` is the record's CreateTime, stamped by the producer client, so producer -> broker time is not
observable from it and is not reported. ``visible_at`` has the resolution of the poll interval (1 s). The
Spark micro-batch durations recorded during the run (monitoring.stream_progress) are stored alongside, since
they explain most of the latency. Needs the core and streaming services. Appends to
benchmarks/results/latency.json.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import psycopg  # noqa: E402
import pyarrow.dataset as ds  # noqa: E402

from nexusflow.config import get_settings  # noqa: E402
from nexusflow.events.generator import EventGenerator, FaultConfig, GeneratorConfig  # noqa: E402
from nexusflow.events.schema import Topics  # noqa: E402
from nexusflow.kafka.producer import EventProducer  # noqa: E402
from nexusflow.lake import committed_files, table_path  # noqa: E402

RESULTS = ROOT / "benchmarks" / "results" / "latency.json"


def pct(values: list[float], q: float) -> float:
    s = sorted(values)
    return round(s[min(len(s) - 1, int(q * len(s)))], 3)


def summary(values: list[float]) -> dict[str, float]:
    return {
        "p50": pct(values, 0.50),
        "p95": pct(values, 0.95),
        "p99": pct(values, 0.99),
        "max": round(max(values), 3),
        "mean": round(statistics.fmean(values), 3),
    }


def batch_stats(dsn: str, since: datetime) -> dict[str, dict[str, float]]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT query_name, count(*), avg(batch_duration_ms) / 1000.0, max(batch_duration_ms) / 1000.0, "
            "avg(num_input_rows) FROM monitoring.stream_progress WHERE recorded_at >= %s GROUP BY 1 ORDER BY 1",
            (since,),
        ).fetchall()
    return {
        q: {
            "batches": n,
            "mean_duration_s": round(float(m), 1),
            "max_duration_s": round(float(x), 1),
            "mean_input_rows": round(float(r)),
        }
        for q, n, m, x, r in rows
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=20.0, help="events per second")
    ap.add_argument("--seconds", type=int, default=120, help="publishing duration")
    ap.add_argument("--timeout", type=int, default=300, help="seconds to wait for the last event after publishing")
    args = ap.parse_args()
    s = get_settings()
    silver = table_path("silver", "events")
    seen_files = set(committed_files(silver))  # everything already committed is ignored

    gen = EventGenerator(GeneratorConfig(seed=int(time.time()), faults=FaultConfig.none()))
    events = (e for e in gen.generate() if e.topic != Topics.LABELS)
    producer = EventProducer(s.kafka_bootstrap, client_id="nexusflow-latency-probe")
    pending: set[str] = set()
    t_start = time.monotonic()
    run_started = datetime.now(UTC)
    sent = 0
    visible: dict[str, dict] = {}

    def poll() -> None:
        new = [f for f in committed_files(silver) if f not in seen_files]
        if not new:
            return
        now = datetime.now(UTC)
        seen_files.update(new)
        tbl = ds.dataset(new, format="parquet").to_table(columns=["event_id", "ingestion_ts"])
        for row in tbl.to_pylist():
            eid = str(row["event_id"])
            if eid in pending and eid not in visible:
                visible[eid] = {"visible_at": now, "ingestion_ts": row["ingestion_ts"]}

    next_poll = time.monotonic()
    while time.monotonic() - t_start < args.seconds:
        due = int((time.monotonic() - t_start) * args.rate) + 1
        while sent < due:
            em = next(events)
            producer.send(em.topic, em.key, em.value)
            pending.add(em.value["event_id"])
            sent += 1
        if time.monotonic() >= next_poll:
            poll()
            next_poll += 1.0
        time.sleep(0.01)
    producer.flush()
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline and len(visible) < len(pending):
        poll()
        time.sleep(1.0)

    def utc(ts: datetime) -> datetime:
        return ts if ts.tzinfo else ts.replace(tzinfo=UTC)  # Spark TIMESTAMP is written as UTC

    total = [(v["visible_at"] - utc(v["ingestion_ts"])).total_seconds() for v in visible.values()]
    result = {
        "ran_at": datetime.now(UTC).isoformat(),
        "rate_per_second": args.rate,
        "seconds": args.seconds,
        "stream_trigger": s.stream_trigger,
        "validation_partitions": s.validation_partitions or "default parallelism",
        "sent": sent,
        "visible_in_silver": len(visible),
        "missing": len(pending) - len(visible),
        "poll_resolution_s": 1.0,
        "end_to_end_s": summary(total) if total else None,
        "spark_batches_during_run": batch_stats(s.warehouse_dsn, run_started),
    }
    history = json.loads(RESULTS.read_text(encoding="utf-8")) if RESULTS.exists() else []
    history.append(result)
    RESULTS.write_text(json.dumps(history, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["missing"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
