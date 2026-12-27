"""Failure-scenario tests against the running platform. Writes benchmarks/results/reliability.json.

    python scripts/reliability.py [scenario ...]     (default: all)

Scenarios: postgres_down, kafka_down, model_unavailable, bad_data_surge. The hard kill of the Spark job
is covered by tests/integration/test_streaming_recovery.py. Needs core + streaming + app running.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402

from nexusflow.api.client import api_client  # noqa: E402
from nexusflow.config import get_settings  # noqa: E402

S = get_settings()
API = f"http://127.0.0.1:{S.api_port}"


def stack(*args: str) -> None:
    subprocess.run(
        [sys.executable, "-m", "nexusflow.stack", *args], cwd=ROOT, check=True, timeout=600, stdout=subprocess.DEVNULL
    )


def client() -> httpx.Client:
    """Fresh authenticated client per call: scenarios restart the API, which drops pooled connections."""
    return api_client(timeout=60)


def get(path: str, timeout: float = 30) -> httpx.Response:
    with client() as c:
        return c.get(path, timeout=timeout)


def wait_until(check: Callable[[], bool], timeout: float, every: float = 2.0) -> float:
    """Seconds until ``check()`` is true; raises TimeoutError otherwise."""
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            if check():
                return round(time.monotonic() - t0, 1)
        except httpx.HTTPError:
            pass
        time.sleep(every)
    raise TimeoutError(f"condition not met within {timeout}s")


def publish(events: int, seed: int, env: dict[str, str] | None = None) -> str:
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
            str(events),
            "--seed",
            str(seed),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=900,
        env={**os.environ, **(env or {})},
        encoding="utf-8",
        errors="replace",
    )
    lines = [ln for ln in (out.stdout + out.stderr).splitlines() if "done:" in ln]
    return lines[-1].split("done: ", 1)[1] if lines else (out.stderr or out.stdout)[-500:]


def postgres_down() -> dict[str, Any]:
    stack("down", "postgres")
    try:
        health = get("/health").json()
        overview = get("/api/v1/analytics/overview")
        assert overview.status_code == 503, overview.text
        assert health["status"] == "degraded"
        from nexusflow.warehouse.load import run

        try:
            run()
            load_error = None
        except Exception as exc:  # what the Prefect task would retry
            load_error = type(exc).__name__
        assert load_error is not None
    finally:
        stack("up", "postgres")
    restarted = datetime.now(UTC)
    recovered = wait_until(lambda: get("/api/v1/analytics/overview").status_code == 200, 120)
    # Predictions use other connections (Feast online store, MLflow registry): they must recover too.
    body = {"customer_id": "C000042", "amount_usd": 120}
    predictions = wait_until(
        lambda: client().post("/api/v1/predict/fraud", json=body, timeout=60).status_code == 200, 120
    )

    publish(300, int(time.time()) % 1_000_000)  # Spark only reports progress when a micro-batch runs

    def progress_recorded() -> bool:  # Spark's progress recorder must reconnect on its own
        import psycopg

        with psycopg.connect(S.warehouse_dsn) as conn:
            return conn.execute("SELECT max(recorded_at) FROM monitoring.stream_progress").fetchone()[0] > restarted

    streaming_monitoring = wait_until(progress_recorded, 180, every=5)
    return {
        "health_while_down": health["status"],
        "overview_status_while_down": overview.status_code,
        "overview_body": overview.json(),
        "warehouse_load_while_down": load_error,
        "api_recovered_after_s": recovered,
        "predictions_recovered_after_s": predictions,
        "spark_progress_recorded_again_after_s": streaming_monitoring,
    }


def produce_burst(n: int, seed: int, out: dict[str, Any]) -> None:
    """Generate and send ``n`` events with the platform's producer, without needing the broker up front."""
    from datetime import timedelta

    from nexusflow.events.generator import HOURLY_INTENSITY, EventGenerator, GeneratorConfig
    from nexusflow.kafka.producer import EventProducer

    start = datetime.now(UTC) - timedelta(seconds=n / (20 * min(HOURLY_INTENSITY)))
    gen = EventGenerator(GeneratorConfig(seed=seed, start=start, events_per_second=20))
    producer = EventProducer(S.kafka_bootstrap, client_id="reliability")
    sent = 0
    for em in gen.generate(n=n):
        producer.send(em.topic, em.key, em.value)
        sent += 1
    out["undelivered"] = producer.flush(280)  # inside librdkafka's 300 s message timeout
    out["sent"] = sent


def kafka_down() -> dict[str, Any]:
    import psycopg

    seed = int(time.time()) % 1_000_000
    stack("down", "kafka")
    try:
        disconnected = wait_until(lambda: not get("/api/v1/realtime").json()["connected"], 90)
        # Produce while the broker is down: the idempotent producer buffers the records and retries.
        result: dict[str, Any] = {}
        sender = threading.Thread(target=produce_burst, args=(3000, seed, result))
        sender.start()
        time.sleep(20)
    finally:
        stack("up", "kafka")  # always bring the broker back, even if a check failed
    sender.join(timeout=600)
    summary = f"{result.get('sent')} records sent while the broker was down; undelivered {result.get('undelivered')}"
    assert result.get("undelivered") == 0 and result.get("sent", 0) > 0, result
    reconnected = wait_until(lambda: get("/api/v1/realtime").json()["connected"], 120)
    # Spark lost its broker too; its supervisor restarts it. Wait until Silver has the published records.
    t0 = time.monotonic()

    def silver_caught_up() -> bool:
        from confluent_kafka import Consumer, TopicPartition

        c = Consumer({"bootstrap.servers": S.kafka_bootstrap, "group.id": "reliability-probe"})
        total = sum(
            c.get_watermark_offsets(TopicPartition(t, p), timeout=10)[1]
            for t in ("ecommerce.activity", "ecommerce.transactions")
            for p in range(6)
        )
        c.close()
        with psycopg.connect(S.warehouse_dsn) as conn:
            off = conn.execute(
                "SELECT raw->'sources'->0->>'endOffset' FROM monitoring.stream_progress "
                "WHERE query_name = 'silver' ORDER BY recorded_at DESC LIMIT 1"
            ).fetchone()
        done = sum(int(v) for parts in json.loads(off[0]).values() for v in parts.values()) if off and off[0] else 0
        return done >= total

    wait_until(silver_caught_up, 1200, every=15)
    return {
        "live_feed_disconnected_after_s": disconnected,
        "publish_with_broker_down": summary[:200],
        "live_feed_reconnected_after_s": reconnected,
        "spark_caught_up_after_restart_s": round(time.monotonic() - t0, 1),
    }


def model_unavailable() -> dict[str, Any]:
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(S.mlflow_tracking_uri)
    mv = MlflowClient().get_model_version_by_alias("fraud-detector", "champion")
    model_dir = Path(
        MlflowClient().get_model_version_download_uri("fraud-detector", mv.version).removeprefix("file:///")
    )
    hidden = model_dir.with_name(model_dir.name + ".hidden")
    body = {"customer_id": "C000042", "amount_usd": 120}
    shutil.move(model_dir, hidden)
    try:
        stack("down", "api")
        stack("up", "api")  # fresh process: nothing cached
        r = client().post("/api/v1/predict/fraud", json=body, timeout=60)
        other = get("/api/v1/analytics/overview").status_code
        assert r.status_code == 503 and other == 200, (r.status_code, r.text, other)
    finally:
        shutil.move(hidden, model_dir)
    recovered = wait_until(
        lambda: client().post("/api/v1/predict/fraud", json=body, timeout=60).status_code == 200, 120
    )
    return {
        "predict_status_while_missing": r.status_code,
        "detail": r.json()["detail"][:200],
        "analytics_status_meanwhile": other,
        "recovered_after_s": recovered,
        "champion_version": mv.version,
    }


def bad_data_surge() -> dict[str, Any]:
    import psycopg

    with psycopg.connect(S.warehouse_dsn) as conn:
        before = conn.execute("SELECT count(*) FROM raw.quarantine").fetchone()[0]
        alerts_before = conn.execute("SELECT count(*) FROM monitoring.alerts").fetchone()[0]
    summary = publish(
        4000, int(time.time()) % 1_000_000, {"FAULT_MISSING_FIELD_RATE": "0.4", "FAULT_INVALID_TIMESTAMP_RATE": "0.1"}
    )
    from nexusflow.warehouse.load import run as load

    def quarantined() -> bool:
        load()
        with psycopg.connect(S.warehouse_dsn) as conn:
            return conn.execute("SELECT count(*) FROM raw.quarantine").fetchone()[0] - before >= 1000

    waited = wait_until(quarantined, 1500, every=30)
    from nexusflow.quality import run as dq

    results = {r.check_name: (r.status, r.value) for r in dq(run_id="reliability-surge")}
    with psycopg.connect(S.warehouse_dsn) as conn:
        after = conn.execute("SELECT count(*) FROM raw.quarantine").fetchone()[0]
        alerts_after = conn.execute("SELECT count(*) FROM monitoring.alerts").fetchone()[0]
    assert results["invalid_record_rate_1h"][0] == "fail", results
    return {
        "publish": summary[:200],
        "quarantined_new": after - before,
        "quarantine_visible_after_s": waited,
        "invalid_record_rate_1h": results["invalid_record_rate_1h"],
        "invalid_record_rate_24h": results["invalid_record_rate"],
        "alerts_raised": alerts_after - alerts_before,
    }


SCENARIOS = {
    "postgres_down": postgres_down,
    "kafka_down": kafka_down,
    "model_unavailable": model_unavailable,
    "bad_data_surge": bad_data_surge,
}


def main() -> int:
    if S.data_mode != "synthetic":
        raise SystemExit("These scenarios publish generated events. Run them on a separate installation: "
                         "NEXUSFLOW_DATA_DIR=<directory> DATA_MODE=synthetic")  # fmt: skip
    chosen = sys.argv[1:] or list(SCENARIOS)
    out_path = ROOT / "benchmarks" / "results" / "reliability.json"
    report = json.loads(out_path.read_text()) if out_path.exists() else {}
    failed = 0
    for name in chosen:
        print(f"--- {name}", flush=True)
        t0 = time.monotonic()
        try:
            detail, ok = SCENARIOS[name](), True
        except Exception as exc:
            detail, ok = {"error": f"{type(exc).__name__}: {exc}"}, False
            failed += 1
        report[name] = {
            "ok": ok,
            "seconds": round(time.monotonic() - t0, 1),
            "detail": detail,
            "ran_at": datetime.now(UTC).isoformat(),
        }
        print(("PASS " if ok else "FAIL ") + json.dumps(detail, default=str)[:400], flush=True)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
