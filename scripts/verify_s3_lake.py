"""Check a lake written directly to S3, against an S3-compatible server on this machine (never against AWS).

The real Bronze and Silver streaming queries read the platform's own Kafka topics (reading changes nothing there) and
write to a throw-away bucket; the streams are stopped half-way and restarted, then batch Gold runs and every
table is read back the way the warehouse loader reads it:

    <other venv>/python -m pip install "moto[server,s3]"
    python scripts/verify_s3_lake.py --moto <other venv>/Scripts/moto_server --work <empty directory>

A pass shows that Spark, the commit log and the readers work over the S3 protocol. It does not show that they work with
an AWS account: permissions, regions and throttling are untested.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
PORT = 18555
ENDPOINT = f"http://127.0.0.1:{PORT}"
GOLD = ("daily_revenue", "payment_analytics", "fraud_statistics", "conversion_funnel")
results: list[dict] = []


def check(name: str, ok: bool, detail: object = "") -> None:
    results.append({"check": name, "ok": bool(ok), "detail": detail})
    print(f"{'ok  ' if ok else 'FAIL'} {name}  {detail}", flush=True)


def run_streams(batches: int) -> None:
    """Run Bronze and Silver until each has committed ``batches`` more batches with data, then stop them."""
    from streaming.jobs import stream_events as job
    from streaming.session import build_spark

    spark = build_spark("nexusflow-s3-check")
    spark.sparkContext.setLogLevel("ERROR")
    for start in (job.bronze_query, job.silver_query):
        query, seen = start(spark), set()
        end = time.monotonic() + 240
        while len(seen) < batches and time.monotonic() < end:
            if query.exception():
                raise query.exception()
            seen |= {p["batchId"] for p in query.recentProgress if p["numInputRows"]}
            time.sleep(0.5)
        query.stop()


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--moto", required=True)
    p.add_argument("--work", type=Path, required=True)
    p.add_argument("--records", type=int, default=3000, help="records per micro-batch")
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    if any(args.work.iterdir()):
        raise SystemExit("--work must be empty")
    os.environ.update(
        NEXUSFLOW_DATA_DIR=str(args.work.resolve()), NEXUSFLOW_LAKE_URI="s3://nexusflow-check/lake",
        NEXUSFLOW_S3_ENDPOINT_URL=ENDPOINT, AWS_REGION="eu-north-1", AWS_ACCESS_KEY_ID="local-only",
        AWS_SECRET_ACCESS_KEY="local-only", AWS_EC2_METADATA_DISABLED="true", STREAM_TRIGGER="1 second",
        MAX_OFFSETS_PER_TRIGGER=str(args.records), PYTHONPATH=str(ROOT),
    )  # fmt: skip
    os.environ.pop("AWS_PROFILE", None)
    os.environ.pop("AWS_SESSION_TOKEN", None)
    server = subprocess.Popen(
        [args.moto, "-H", "127.0.0.1", "-p", str(PORT)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        for _ in range(60):
            try:
                urllib.request.urlopen(ENDPOINT, timeout=2)
                break
            except OSError:
                time.sleep(1)
        run_checks(args.work)
    finally:
        # The console script starts a child Python on Windows; ending only the parent leaves the server running.
        if os.name == "nt":
            subprocess.run(["taskkill", "/T", "/F", "/PID", str(server.pid)], capture_output=True)
        server.kill()
    failed = [r for r in results if not r["ok"]]
    out = args.work / "s3-verification.json"
    out.write_text(json.dumps({"server": "moto on 127.0.0.1, not AWS", "results": results}, indent=2, default=str))
    print(f"{len(results) - len(failed)}/{len(results)} checks passed; {out}")
    return 1 if failed else 0


def run_checks(work: Path) -> None:
    import boto3

    from nexusflow import lake
    from nexusflow.config import get_settings
    from nexusflow.warehouse import load

    get_settings.cache_clear()
    s3 = boto3.client("s3", endpoint_url=ENDPOINT, region_name="eu-north-1")
    s3.create_bucket(
        Bucket="nexusflow-check", CreateBucketConfiguration={"LocationConstraint": "eu-north-1"}
    )  # fmt: skip

    def step(name: str, *command: str) -> bool:
        t0 = time.monotonic()
        r = subprocess.run([sys.executable, *command], cwd=ROOT, capture_output=True, text=True, errors="replace")
        if r.returncode:
            print(r.stderr[-20000:])
        check(name, r.returncode == 0, f"{time.monotonic() - t0:.0f} s")
        return r.returncode == 0

    def bronze_offsets() -> dict[tuple, list[int]]:
        t = lake.read_table("bronze", "events", columns=["topic", "partition", "offset"])
        found = defaultdict(list)
        for r in t.to_pylist():
            found[(r["topic"], r["partition"])].append(r["offset"])
        return found

    if not step("Bronze and Silver stream to S3", __file__, "--streams"):
        return
    first = sum(len(v) for v in bronze_offsets().values())
    check("Bronze is readable from S3", first > 0, first)
    # A file that a failed attempt left behind: in the table's directory, but not in the commit log.
    path = lake.committed_files(lake.table_path("bronze", "events"))[0]
    bucket, key = path.split("/", 1)
    stray = key.rsplit("/", 1)[0] + "/part-99999-uncommitted.snappy.parquet"
    s3.copy_object(Bucket=bucket, Key=stray, CopySource={"Bucket": bucket, "Key": key})
    check("an uncommitted file is not read", sum(len(v) for v in bronze_offsets().values()) == first)
    if not step("the streams resume after a restart", __file__, "--streams"):
        return
    offsets = bronze_offsets()
    total = sum(len(v) for v in offsets.values())
    check("the restart added records", total > first, f"{first} -> {total}")
    check("no record is stored twice", all(len(v) == len(set(v)) for v in offsets.values()))
    gaps = sum(max(v) - min(v) + 1 - len(set(v)) for v in offsets.values())
    check("no offset is missing between the first and the last", gaps == 0, gaps)
    ids = lake.read_table("silver", "events", columns=["event_id"])["event_id"].to_pylist()
    check("Silver holds every event once", len(ids) == len(set(ids)) > 0, len(ids))
    silver = lake.committed_files(lake.table_path("silver", "events"))
    rows = load._rows(silver[0], load.EVENT_COLUMNS)
    check("the warehouse loader reads Silver files", len(rows) > 0 and len(rows[0]) == len(load.EVENT_COLUMNS))
    if step("batch Gold runs on S3", "-m", "streaming.jobs.gold_batch"):
        gold = {t: lake.read_directory("gold", t).num_rows for t in GOLD}
        again = step("batch Gold runs again", "-m", "streaming.jobs.gold_batch")
        after = {t: lake.read_directory("gold", t).num_rows for t in GOLD}
        check("a repeated batch replaces its partitions", again and gold == after and sum(gold.values()) > 0, after)
    check("nothing was written to a local lake", not (work / "lake").exists())


if __name__ == "__main__":
    if sys.argv[1:] == ["--streams"]:
        run_streams(3)
        raise SystemExit(0)
    raise SystemExit(main())
