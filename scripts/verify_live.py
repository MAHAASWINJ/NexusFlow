"""The live pipeline, checked with real public edits that arrive while it runs. No event is generated or replayed.

    python -m nexusflow.stack up core streaming sources app
    python scripts/verify_live.py

It interrupts the source and the Spark job on purpose, to see that the failure is visible, that the source
continues where it stopped and that nothing is lost or counted twice. Writes benchmarks/results/live.json.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import psycopg  # noqa: E402

from nexusflow import lake  # noqa: E402
from nexusflow.api.client import api_client  # noqa: E402
from nexusflow.config import get_settings  # noqa: E402

S = get_settings()
SOURCE = "wikimedia-eventstreams"
results: list[dict[str, Any]] = []


def check(name: str, ok: Any, detail: Any = "") -> bool:
    results.append({"check": name, "ok": bool(ok), "detail": detail, "at": datetime.now(UTC).isoformat()})
    print(f"{'ok  ' if ok else 'FAIL'} {name}  {json.dumps(detail, default=str)[:260]}", flush=True)
    return bool(ok)


def sql(query: str, *params: Any) -> list[tuple]:
    with psycopg.connect(S.warehouse_dsn) as conn:
        return conn.execute(query, params).fetchall()


def run(*args: str, **env: str) -> None:
    subprocess.run([sys.executable, "-m", *args], cwd=ROOT, check=True, capture_output=True, env={**os.environ, **env})


def until(ready: Callable[[], Any], timeout: float, every: float = 2.0) -> Any:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if found := ready():
            return found
        time.sleep(every)
    return None


def state() -> dict[str, Any]:
    cols = "status, received, published, last_success_at, last_event_at, last_error, last_error_at, reconnects"
    row = sql(f"SELECT {cols} FROM monitoring.source_state WHERE source = %s", SOURCE)[0]
    return dict(zip(cols.split(", "), row, strict=True))


def live_edits(since: datetime) -> dict[str, dict[str, Any]]:
    """Live edits in Silver by event id, with how often each is there."""
    import pyarrow as pa
    import pyarrow.compute as pc

    t = lake.read_table("silver", "events", columns=["event_id", "event_ts", "order_id", "data_mode", "event_date"])
    if not t.num_rows:
        return {}
    # Spark stores UTC without saying so.
    utc = t["event_ts"].cast(pa.timestamp("us")).cast(pa.timestamp("us", "UTC"))
    t = t.set_column(t.column_names.index("event_ts"), "event_ts", utc)
    t = t.filter(pc.and_(pc.equal(t["data_mode"], "live"), pc.greater_equal(t["event_ts"], since)))
    out: dict[str, dict[str, Any]] = {}
    for r in t.select(["event_id", "event_ts", "order_id"]).to_pylist():
        out.setdefault(r["event_id"], {**r, "times": 0})["times"] += 1
    return out


def main() -> int:
    if S.data_mode != "live":
        raise SystemExit("DATA_MODE is not live")
    api = api_client()
    started = datetime.now(UTC)
    source = lambda: api.get("/api/v1/sources").json()["current"]  # noqa: E731

    # 1-3: from the internet into Kafka
    connection = json.loads(subprocess.run([sys.executable, "-m", "nexusflow.connectors.run", "check"], cwd=ROOT,
                                           check=True, capture_output=True, text=True).stdout)  # fmt: skip
    check("1 the source connects", connection["event_age_s"] is not None, connection)
    first = state()
    later = until(lambda: (n := state())["received"] > first["received"] + 100 and n, 60) or state()
    got = {k: later[k] - first[k] for k in ("received", "published")}
    check("2 real records are received", got["received"] > 100 and got["published"] > 0, got)
    ends = lambda: {t["topic"]: t["messages"] for t in api.get("/api/v1/monitoring/kafka").json()["topics"]}  # noqa: E731
    before = ends()["wiki.edits"]
    grown = until(lambda: ends()["wiki.edits"] > before, 30)
    check("3 they enter Kafka", grown, {"wiki.edits": [before, ends()["wiki.edits"]]})

    # 4-5: Spark and the lakehouse
    edits = until(lambda: live_edits(started), 180, 5) or {}
    newest = max((e["event_ts"] for e in edits.values()), default=None)
    check("4 Spark processes them", edits, {"edits_since_start": len(edits), "newest": newest})
    raw = lake.read_table("bronze", "events", columns=["value", "topic"])
    sample = next(iter(edits), "")
    in_bronze = any(sample in v for v, t in zip(raw["value"].to_pylist()[::-1], raw["topic"].to_pylist()[::-1],
                                                strict=True) if t == "wiki.edits") if sample else False  # fmt: skip
    check("5 the same edit is in Bronze and Silver", in_bronze, edits.get(sample))

    # 6-7: warehouse and features
    run("nexusflow.warehouse.load")
    run("nexusflow.warehouse.dbt", "build")
    n = (
        sql("SELECT count(*) FROM staging.stg_page_edits WHERE edit_id = %s", edits[sample]["order_id"])[0][0]
        if sample
        else 0
    )
    check("6 dbt builds models from them", n == 1, {"edit": edits.get(sample, {}).get("order_id"), "rows": n})
    run("nexusflow.features.store", "materialize")
    feature = sql("SELECT max(feature_ts), count(*) FROM features.feat_edit_user_hourly WHERE feature_ts > now() - interval '3 hours'")[0]  # noqa: E501  # fmt: skip
    check("7 features are computed from recent edits", feature[1] > 0, {"newest": feature[0], "rows": feature[1]})

    # 8-9: predictions and the dashboard's data
    scored = until(lambda: sql(
        "SELECT entity_id, round(score::numeric, 4), model_version, event_ts, predicted_at FROM monitoring.predictions "
        "WHERE model_name = 'edit-revert-risk' AND source = 'live' AND predicted_at > %s ORDER BY id DESC LIMIT 1", started,  # noqa: E501
    ), 60)  # fmt: skip
    check("8 live edits are scored by the registered model", scored, scored and scored[0])
    snap = api.get("/api/v1/realtime").json()
    shown = [e for e in snap["recent_events"] if e["data_mode"] == "live"]
    check("9 the dashboard's feed carries them", snap["live_records_per_second_1m"] > 0 and shown,
          {"per_second": snap["live_records_per_second_1m"], "delay_s": snap["live_delay_s"],
           "indicator": source()["indicator"]})  # fmt: skip

    # 10-11: the source goes away and comes back
    run("nexusflow.stack", "down", "ingest")
    stopped = datetime.now(UTC)
    good = state()["last_success_at"]
    generated = sql("SELECT count(*) FROM raw.events WHERE data_mode = 'synthetic'")[0][0]
    run("nexusflow.stack", "up", "ingest", WIKIMEDIA_STREAM_URL="http://127.0.0.1:9/unreachable")
    # Not the error of an earlier outage, which stays visible while the source is stopped.
    failed = until(lambda: (n := state())["last_error_at"] and n["last_error_at"] > stopped and n, 90)
    lost = source()
    gap_from = datetime.now(UTC)
    time.sleep(20)  # edits made now can only arrive through the resumed cursor
    gap_to = datetime.now(UTC)
    same = datetime.fromisoformat(lost["last_success_at"]) == good
    synthetic = [e for e in api.get("/api/v1/realtime").json()["recent_events"] if e["data_mode"] == "synthetic"]
    check("10 a lost connection is shown, with its error and last success", failed and lost["indicator"] == "DISCONNECTED"  # noqa: E501
          and "127.0.0.1:9" in lost["last_error"] and same
          and not synthetic and not generated, {k: lost[k] for k in ("indicator", "last_error", "last_success_at")})  # fmt: skip  # noqa: E501
    run("nexusflow.stack", "down", "ingest")
    run("nexusflow.stack", "up", "ingest")
    back = until(lambda: (c := source())["indicator"] == "LIVE" and c, 60) or source()
    caught = until(lambda: [e for e in live_edits(gap_from).values() if e["event_ts"] < gap_to], 150, 5) or []
    check("11 it resumes and delivers what it missed", back["indicator"] == "LIVE" and caught,
          {"edits_made_while_disconnected": len(caught)})  # fmt: skip

    # 12: Spark restarts; every edit is still there exactly once
    run("nexusflow.stack", "down", "spark-streaming")
    time.sleep(5)
    restart = datetime.now(UTC)
    run("nexusflow.stack", "up", "spark-streaming")
    fresh = until(lambda: any(e["event_ts"] > restart for e in live_edits(restart).values()), 240, 5)
    edits = live_edits(started)
    twice = [i for i, e in edits.items() if e["times"] > 1]
    from nexusflow.kafka.reconcile import find_missing

    report, _ = find_missing()
    check("12 a restart loses and repeats nothing", fresh and not twice and report.lost == 0,
          {"edits": len(edits), "twice": len(twice), "lost": report.lost, "bronze_records": report.bronze})  # fmt: skip

    out = ROOT / "benchmarks" / "results" / "live.json"
    ok = all(r["ok"] for r in results)
    summary = {
        "started_at": started,
        "finished_at": datetime.now(UTC),
        "passed": ok,
        "source": SOURCE,
        "checks": results,
    }
    out.write_text(json.dumps({**summary, "checks": results}, indent=2, default=str), encoding="utf-8")
    print(f"{sum(r['ok'] for r in results)}/{len(results)} checks passed; {out}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
