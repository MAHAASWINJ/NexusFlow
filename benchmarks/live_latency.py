"""How far behind the real world the running platform is, measured on the live source's own events.

    python benchmarks/live_latency.py --minutes 30

Nothing is published: the script reads what the platform recorded about the last live edits.

  source to Kafka     Kafka timestamp - time of the edit (includes Wikimedia's own delay)
  edit to Silver      commit time of the Silver file - time of the edit
  edit to prediction  time of the prediction - time of the edit
  scoring             feature lookup and model, as logged with each prediction

Silver on the local disk only: the commit time is the file's modification time. Writes
benchmarks/results/live_latency.json.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402
import psutil  # noqa: E402
import psycopg  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from nexusflow import lake  # noqa: E402
from nexusflow.config import get_settings  # noqa: E402


def summary(values: Any) -> dict[str, float]:
    v = np.asarray(values, float)
    if not len(v):
        return {"n": 0}
    p50, p95, p99 = (round(float(x), 3) for x in np.percentile(v, [50, 95, 99]))
    return {"n": len(v), "p50": p50, "p95": p95, "p99": p99, "max": round(float(v.max()), 3)}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--minutes", type=float, default=30)
    args = p.parse_args()
    s = get_settings()
    since = datetime.now(UTC) - timedelta(minutes=args.minutes)
    to_kafka: list[float] = []
    to_silver: list[float] = []
    for path in lake.committed_files(lake.table_path("silver", "events")):
        committed = Path(path).stat().st_mtime
        if committed < since.timestamp():
            continue
        t = pq.read_table(path, columns=["event_ts", "kafka_ts", "data_mode"], partitioning=None)
        for col in ("event_ts", "kafka_ts"):  # Spark stores UTC without saying so
            i = t.column_names.index(col)
            t = t.set_column(i, col, t[col].cast(pa.timestamp("us")).cast(pa.timestamp("us", "UTC")))
        for r in t.to_pylist():
            if r["data_mode"] == "live" and r["kafka_ts"] >= since:
                to_kafka.append((r["kafka_ts"] - r["event_ts"]).total_seconds())
                to_silver.append(committed - r["event_ts"].timestamp())
    with psycopg.connect(s.warehouse_dsn) as conn:
        rows = conn.execute(
            "SELECT extract(epoch FROM predicted_at - event_ts)::float8, latency_ms::float8 "
            "FROM monitoring.predictions WHERE source = 'live' AND model_name = 'edit-revert-risk' "
            "AND predicted_at >= %s AND event_ts IS NOT NULL",
            (since,),
        ).fetchall()
    result = {
        "measured_at": datetime.now(UTC).isoformat(),
        "window_minutes": args.minutes,
        "conditions": {
            "trigger": s.stream_trigger, "cpu_percent": psutil.cpu_percent(1),
            "memory_available_mb": round(psutil.virtual_memory().available / 2**20), "logical_cpus": psutil.cpu_count(),
        },
        "source_to_kafka_s": summary(to_kafka),
        "edit_to_silver_s": summary(to_silver),
        "edit_to_prediction_s": summary([r[0] for r in rows]),
        "scoring_ms": summary([r[1] for r in rows if r[1] is not None]),
    }  # fmt: skip
    out = ROOT / "benchmarks" / "results" / "live_latency.json"
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
