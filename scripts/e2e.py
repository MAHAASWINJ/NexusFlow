"""End-to-end workflow on generated data: the 11 platform steps, each verified, with timings.

    python scripts/e2e.py [--events 6000] [--skip-training]

Requires the core and streaming services (python -m nexusflow.stack up core streaming); starts the
API itself if it is not running. Writes benchmarks/results/e2e.json.
"""

from __future__ import annotations

import argparse
import json
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import psycopg  # noqa: E402

from nexusflow.api.client import api_client  # noqa: E402
from nexusflow.config import get_settings  # noqa: E402

S = get_settings()
API = f"http://127.0.0.1:{S.api_port}"
_client = None


def client():
    """Authenticated client (service token); created lazily so a missing secret fails at use."""
    global _client
    if _client is None:
        _client = api_client()
    return _client


results: list[dict[str, Any]] = []


def step(n: int, name: str):
    def wrap(fn: Callable[[], dict[str, Any]]):
        def run() -> dict[str, Any]:
            t0 = time.monotonic()
            print(f"[{n:>2}/11] {name} ...", flush=True)
            try:
                detail = fn()
                ok = True
            except Exception as exc:  # report and stop: later steps depend on earlier ones
                detail, ok = {"error": f"{type(exc).__name__}: {exc}"}, False
            r = {"step": n, "name": name, "ok": ok, "seconds": round(time.monotonic() - t0, 1), "detail": detail}
            results.append(r)
            summary = json.dumps(detail, default=str)[:300]
            print(f"        {'OK  ' if ok else 'FAIL'} {r['seconds']}s {summary}", flush=True)
            if not ok:
                raise SystemExit(finish(1))
            return detail

        return run

    return wrap


def port_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def stack(*args: str) -> str:
    return subprocess.run(
        [sys.executable, "-m", "nexusflow.stack", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=600,
        check=True,
    ).stdout


def sql(query: str, *params) -> list[tuple]:
    with psycopg.connect(S.warehouse_dsn) as conn:
        return conn.execute(query, params).fetchall()


def finish(code: int) -> int:
    out = ROOT / "benchmarks" / "results" / "e2e.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(
            {
                "finished_at": datetime.now(UTC).isoformat(),
                "passed": code == 0,
                "total_seconds": round(sum(r["seconds"] for r in results), 1),
                "steps": results,
            },
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )
    print(f"\n{'PASSED' if code == 0 else 'FAILED'}: {sum(r['ok'] for r in results)}/11 steps; report {out}")
    return code


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=6000)
    p.add_argument("--skip-training", action="store_true")
    args = p.parse_args()
    if S.data_mode != "synthetic":
        raise SystemExit("this check publishes generated events and must not mix them with real ones: use an "
                         "installation with DATA_MODE=synthetic (for live data: scripts/verify_live.py)")  # fmt: skip
    seed = int(time.time()) % 1_000_000
    state: dict[str, Any] = {}

    @step(1, "Platform services running")
    def services() -> dict:
        status = stack("status")
        lines = {line.split()[0]: line for line in status.splitlines() if line.strip()}
        for svc in ("postgres", "kafka", "spark-streaming"):
            if "running" not in lines.get(svc, ""):
                raise RuntimeError(f"{svc} is not running; start with: python -m nexusflow.stack up core streaming")
        subprocess.run([sys.executable, "-m", "nexusflow.bootstrap"], cwd=ROOT, check=True, capture_output=True)
        return {"status": status.split("\n")[:3]}

    @step(2, "Generate events with injected faults and publish to Kafka")
    def publish() -> dict:
        out = subprocess.run(
            [
                sys.executable,
                "-m",
                "nexusflow.events.publish",
                "--source",
                "generator",
                "--mode",
                "burst",
                "--events",
                str(args.events),
                "--seed",
                str(seed),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=600,
            check=True,
            encoding="utf-8",
            errors="replace",
        )
        line = [ln for ln in (out.stdout + out.stderr).splitlines() if "done:" in ln][-1]
        state["published_at"] = datetime.now(UTC)
        return {"seed": seed, "summary": line.split("done: ", 1)[1][:250]}

    @step(3, "Spark streams Bronze, Silver and Quarantine (validated, de-duplicated)")
    def streaming() -> dict:
        from confluent_kafka import Consumer, TopicPartition

        c = Consumer({"bootstrap.servers": S.kafka_bootstrap, "group.id": "e2e-probe"})
        ends = {
            (t, p): c.get_watermark_offsets(TopicPartition(t, p), timeout=10)[1]
            for t in ("ecommerce.activity", "ecommerce.transactions", "wiki.edits")
            for p in range(6)
        }
        c.close()
        total = sum(ends.values())
        deadline = time.monotonic() + 1200
        while time.monotonic() < deadline:
            done = {}
            for q, off in sql(
                "SELECT DISTINCT ON (query_name) query_name, raw->'sources'->0->>'endOffset' "
                "FROM monitoring.stream_progress WHERE query_name IN ('bronze','silver','quarantine') "
                "ORDER BY query_name, recorded_at DESC"
            ):
                o = json.loads(off) if off else {}
                done[q] = sum(int(o.get(t, {}).get(str(p), 0)) for t, p in ends)
            if len(done) == 3 and all(v >= total for v in done.values()):
                return {"kafka_offsets": total, "processed": done}
            time.sleep(15)
        raise TimeoutError(f"streaming did not catch up: {done} of {total}")

    @step(4, "Incremental warehouse load (upsert on event_id)")
    def load() -> dict:
        from nexusflow.warehouse.load import run

        r = run()
        dup = sql("SELECT count(*) - count(DISTINCT event_id) FROM raw.events")[0][0]
        if dup:
            raise AssertionError(f"{dup} duplicate event_ids in raw.events")
        return {"files": r.files, "rows_inserted": r.rows_inserted, "duplicates": dup}

    @step(5, "Data-quality checks")
    def quality() -> dict:
        from nexusflow.quality import run

        res = run(run_id=f"e2e-{seed}")
        return {r.check_name: r.status for r in res}

    @step(6, "dbt build (models and tests)")
    def dbt() -> dict:
        from nexusflow.warehouse.dbt import run_dbt

        r = run_dbt("build")
        if not r.success:
            raise AssertionError(r.failures[:3])
        return r.counts

    @step(7, "Feast: apply definitions and materialize the online store")
    def features() -> dict:
        from nexusflow.features.store import apply, materialize

        names = apply()
        end = materialize()
        return {"objects": names, "materialized_to": end.isoformat()}

    @step(8, "Train, evaluate and register both models (MLflow)")
    def training() -> dict:
        if args.skip_training:
            from nexusflow.monitoring.registry import champion_version

            return {
                "skipped": True,
                "fraud_champion": champion_version("fraud-detector").version,
                "purchase_champion": champion_version("purchase-propensity").version,
            }
        from nexusflow.ml.train_fraud import train as train_fraud
        from nexusflow.ml.train_purchase import train as train_purchase

        p, f = train_purchase(), train_fraud()
        return {
            "purchase": {"version": p.version, "promoted": p.promoted, "pr_auc": round(p.challenger_metric, 4)},
            "fraud": {"version": f.version, "promoted": f.promoted, "pr_auc": round(f.challenger_metric, 4)},
        }

    @step(9, "Serve predictions through the API")
    def serving() -> dict:
        if not port_open(S.api_port):
            stack("up", "api")
        time.sleep(2)
        health = client().get("/health", timeout=30).json()
        cust = client().get("/api/v1/analytics/customers?limit=1", timeout=30).json()[0]
        fraud = (
            client()
            .post(
                "/api/v1/predict/fraud",
                timeout=30,
                json={
                    "customer_id": cust["customer_id"],
                    "amount_usd": 2400,
                    "country": "IN" if cust["home_country"] != "IN" else "US",
                    "device_type": "tablet",
                    "payment_method": "bank_transfer",
                    "failed_attempts_this_order": 3,
                    "session_views": 1,
                    "session_seconds_to_payment": 40,
                },
            )
            .json()
        )
        purchase = client().get(f"/api/v1/predict/purchase/{cust['customer_id']}", timeout=30).json()
        if "score" not in fraud or "probability_purchase_7d" not in purchase:
            raise AssertionError({"fraud": fraud, "purchase": purchase})
        return {
            "health": health["status"],
            "fraud": {k: fraud[k] for k in ("score", "decision", "reasons", "latency_ms")},
            "purchase": {k: purchase[k] for k in ("probability_purchase_7d", "segment", "latency_ms")},
        }

    @step(10, "Monitoring: drift reports, live scoring, alerts")
    def monitoring() -> dict:
        drift = client().post("/api/v1/monitoring/drift/run", timeout=300).json()
        live = client().get("/api/v1/realtime", timeout=30).json()
        alerts = client().get("/api/v1/monitoring/alerts", timeout=30).json()
        return {
            "drift": [(d["model_name"], d["kind"], d["status"]) for d in drift],
            "live_feed_connected": live["connected"],
            "payments_scored_live": live["totals"].get("payments_scored", 0),
            "open_alerts": len(alerts),
        }

    @step(11, "Dashboard served with live data")
    def dashboard() -> dict:
        html = client().get("/", timeout=30)
        pages = ["/", "/live", "/fraud", "/models", "/drift", "/pipeline"]
        codes = {p: client().get(f"{p}", timeout=30).status_code for p in pages}
        if html.status_code != 200 or '<div id="root">' not in html.text or any(c != 200 for c in codes.values()):
            raise AssertionError(codes)
        recent = sql(
            "SELECT count(*) FROM monitoring.predictions WHERE predicted_at > %s",
            state["published_at"] - timedelta(minutes=1),
        )[0][0]
        return {"pages": codes, "predictions_logged_since_publish": recent}

    for fn in (services, publish, streaming, load, quality, dbt, features, training, serving, monitoring, dashboard):
        fn()
    return finish(0)


if __name__ == "__main__":
    raise SystemExit(main())
