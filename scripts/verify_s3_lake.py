"""Check a lake written directly to object storage, against the SeaweedFS server that NexusFlow ships with.

The real Bronze and Silver streaming queries read the platform's own Kafka topics (reading changes nothing there) and
write to a server with its own empty data directory; the streams are stopped half-way and restarted, then batch Gold
runs and every table is read back the way the warehouse loader reads it:

    python -m nexusflow.stack fetch --storage
    python scripts/verify_s3_lake.py --work <empty directory>

Needs Kafka with data, and `stack down storage` first: the test server uses the same ports.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from nexusflow.config import get_settings  # noqa: E402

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
        query = start(spark)
        seen: set[int] = set()
        end = time.monotonic() + 240
        while len(seen) < batches and time.monotonic() < end:
            if query.exception():
                raise query.exception()
            seen |= {p["batchId"] for p in query.recentProgress if p["numInputRows"]}
            time.sleep(0.5)
        query.stop()


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--work", type=Path, required=True)
    p.add_argument("--records", type=int, default=3000, help="records per micro-batch")
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    if any(args.work.iterdir()):
        raise SystemExit("--work must be empty")
    from nexusflow import stack

    if stack.port_open(stack.SEAWEED_PORT):
        raise SystemExit("the object store is running; stop it first: python -m nexusflow.stack down storage")
    os.environ.update(
        NEXUSFLOW_DATA_DIR=str(args.work.resolve()), STORAGE_BACKEND="s3", S3_BUCKET="nexusflow-check",
        S3_ENDPOINT_URL=f"http://127.0.0.1:{stack.SEAWEED_PORT}", S3_ACCESS_KEY="check-only",
        S3_SECRET_KEY=secrets.token_urlsafe(16), STREAM_TRIGGER="1 second",
        MAX_OFFSETS_PER_TRIGGER=str(args.records), PYTHONPATH=str(ROOT),
    )  # fmt: skip
    get_settings.cache_clear()
    s = get_settings()
    stack.start("seaweedfs", s)
    try:
        run_checks(args.work)
    finally:
        stack.stop("seaweedfs", s)
    failed = [r for r in results if not r["ok"]]
    out = args.work / "s3-verification.json"
    out.write_text(json.dumps({"server": "SeaweedFS on 127.0.0.1", "results": results}, indent=2, default=str))
    print(f"{len(results) - len(failed)}/{len(results)} checks passed; {out}")
    return 1 if failed else 0


def run_checks(work: Path) -> None:
    from nexusflow import lake, objectstore
    from nexusflow.warehouse import load

    s = get_settings()
    objectstore.init_when_ready(s)
    check("the bucket is created and usable", True)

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
    objectstore.filesystem().copy_file(path, f"{bucket}/{stray}")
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
