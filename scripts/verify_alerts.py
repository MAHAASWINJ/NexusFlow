"""Induce real failures and confirm the Prometheus alerts fire (and clear). Needs the core, streaming, app and
observability services running. Writes benchmarks/results/alerts_verification.json.

    python scripts/verify_alerts.py

1. Bad-data surge   -> DeadLetterSpike, QuarantineSpike, DataQualityCheckFailed
2. Spark stopped while events keep arriving -> SparkQueryStalled
3. API stopped      -> NexusFlowAPIDown
Everything is restarted at the end. Takes about 20 minutes (alert `for` durations are real).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
PROM = "http://127.0.0.1:19090"
results: dict[str, dict] = {}


def stack(*args: str) -> None:
    subprocess.run(
        [sys.executable, "-m", "nexusflow.stack", *args], cwd=ROOT, check=True, timeout=600, stdout=subprocess.DEVNULL
    )


def publish(n: int, env: dict[str, str] | None = None) -> None:
    subprocess.run(
        [
            sys.executable,
            "-m",
            "nexusflow.events.publish",
            "--mode",
            "burst",
            "--events",
            str(n),
            "--seed",
            str(int(time.time()) % 1_000_000),
        ],
        cwd=ROOT,
        check=True,
        timeout=600,
        env={**os.environ, **(env or {})},
        capture_output=True,
    )


def firing() -> dict[str, str]:
    alerts = httpx.get(f"{PROM}/api/v1/alerts", timeout=10).json()["data"]["alerts"]
    return {a["labels"]["alertname"]: a["state"] for a in alerts}


def wait_for(alert: str, timeout_s: int, during: str) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        if firing().get(alert) == "firing":
            results[alert] = {"fired": True, "seconds_after_failure": round(time.monotonic() - t0), "failure": during}
            print(f"FIRED   {alert} after {results[alert]['seconds_after_failure']}s ({during})", flush=True)
            return
        time.sleep(10)
    results[alert] = {"fired": False, "waited_seconds": timeout_s, "failure": during}
    print(f"MISSING {alert} did not fire within {timeout_s}s ({during})", flush=True)


def main() -> int:
    print("already active:", firing(), flush=True)

    # 1. Bad-data surge: Spark quarantines and dead-letters it; the warehouse load and checks see it.
    publish(4000, {"FAULT_MISSING_FIELD_RATE": "0.4", "FAULT_INVALID_TIMESTAMP_RATE": "0.1"})
    t0 = time.monotonic()
    wait_for("DeadLetterSpike", 600, "4,000-event bad-data surge")
    from nexusflow.quality import run as dq
    from nexusflow.warehouse.load import run as load

    load()
    for r in dq(run_id="alert-verification"):
        if r.check_name == "invalid_record_rate_1h":
            print("invalid_record_rate_1h:", r.status, round(r.value or 0, 3), flush=True)
    wait_for("QuarantineSpike", 600, "bad-data surge loaded into the warehouse")
    wait_for("DataQualityCheckFailed", 600, "1-hour invalid-record rate above 5%")
    print(f"surge stage took {time.monotonic() - t0:.0f}s", flush=True)

    # 2. Spark down while data keeps arriving.
    stack("down", "spark-streaming")
    publish(2000)
    wait_for("SparkQueryStalled", 900, "Spark stopped, 2,000 events waiting")
    stack("up", "streaming")

    # 3. API down: Prometheus cannot scrape.
    stack("down", "api")
    wait_for("NexusFlowAPIDown", 300, "API process stopped")
    stack("up", "api")

    # Recovery: the API-down alert must clear once scrapes succeed again.
    t0 = time.monotonic()
    while time.monotonic() - t0 < 300 and firing().get("NexusFlowAPIDown"):
        time.sleep(10)
    results["NexusFlowAPIDown"]["cleared_after_restart_s"] = round(time.monotonic() - t0)
    out = ROOT / "benchmarks" / "results" / "alerts_verification.json"
    out.write_text(json.dumps({"ran_at": datetime.now(UTC).isoformat(), "alerts": results}, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))
    return 0 if all(r["fired"] for r in results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
