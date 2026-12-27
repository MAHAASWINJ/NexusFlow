"""From a fresh clone to a running platform on real data, locally. No cloud account, no API key, no Docker.

    python scripts/quickstart.py                 # live public edits, plus replayed real transactions (BATCH)
    python scripts/quickstart.py --no-replay     # the live stream only
    python scripts/quickstart.py --synthetic     # generated data, for development and CI: never chosen for you
    python scripts/quickstart.py --synthetic --verify    # then the 11-step end-to-end check (scripts/e2e.py)

The live source needs internet access. If it cannot be reached the script stops and says so; it does not
continue with generated data. A reverted-edit model needs days of edit history, which Wikimedia's rate limit
stretches over hours: the script starts that download in the background and prints what to run afterwards.

Prerequisites (docs/LOCAL_SETUP.md): Python 3.12 with the project's dependencies installed, Java 17+,
PostgreSQL server binaries (initdb, pg_ctl), and Node 20+ for the dashboard. Each step is idempotent, so
rerunning after a failure continues where it stopped. Every step prints what it runs; a failing step
stops the script with its exit code.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
MIN_DAYS = 30
DATA = Path(os.environ.get("NEXUSFLOW_DATA_DIR") or ROOT / "data").resolve()


# State of the commands run here stays in data/, like the managed services' (nexusflow.stack.child_env):
# Prefect's database and temp files would otherwise go to the home directory and the system drive.
LOCAL_STATE = {
    "PREFECT_HOME": str(DATA / "prefect"),
    "TMP": str(DATA / "tmp"),
    "TEMP": str(DATA / "tmp"),
    "TMPDIR": str(DATA / "tmp"),
}


def run(*cmd: str, cwd: Path = ROOT, env: dict[str, str] | None = None) -> None:
    print(f"\n$ {' '.join(cmd)}", flush=True)
    for d in ("prefect", "tmp"):
        (DATA / d).mkdir(parents=True, exist_ok=True)
    subprocess.run(cmd, cwd=cwd, check=True, env={**os.environ, "PYTHONUTF8": "1", **LOCAL_STATE, **(env or {})})


def py(*args: str, env: dict[str, str] | None = None) -> None:
    run(PY, *args, env=env)


def prerequisites() -> None:
    problems = []
    if sys.version_info[:2] != (3, 12):
        problems.append(f"Python 3.12 is required (this is {sys.version.split()[0]})")
    try:
        import pyspark  # noqa: F401
    except ImportError:
        problems.append("dependencies missing: pip install -r requirements/platform.lock.txt")
    sys.path.insert(0, str(ROOT))
    try:
        from nexusflow.stack import JAVA_HOME, pg_bin

        if not (JAVA_HOME / "bin" / ("java.exe" if os.name == "nt" else "java")).exists():
            problems.append(f"Java 17+ not found (looked in {JAVA_HOME}); install a JDK or set JAVA_HOME")
        for tool in ("initdb", "pg_ctl"):
            pg_bin(tool)
    except RuntimeError as exc:
        problems.append(str(exc))
    except ImportError:
        pass  # reported above
    if problems:
        sys.exit("prerequisites:\n  - " + "\n  - ".join(problems) + "\nsee docs/LOCAL_SETUP.md")


def kafka_records() -> int:
    """Records currently retained in the ingest topics."""
    from confluent_kafka import TopicPartition

    from nexusflow.config import get_settings
    from nexusflow.kafka.clients import Consumer

    c = Consumer({"bootstrap.servers": get_settings().kafka_bootstrap, "group.id": "quickstart-probe"})
    try:
        total = 0
        for t in ("ecommerce.activity", "ecommerce.transactions"):
            for p in c.list_topics(t, timeout=10).topics[t].partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(t, p), timeout=10)
                total += hi - lo
        return total
    finally:
        c.close()


def wait_for_live_events(timeout_s: int = 120) -> None:
    import psycopg

    from nexusflow.config import get_settings

    deadline = time.monotonic() + timeout_s
    row = None
    while time.monotonic() < deadline:
        with psycopg.connect(get_settings().warehouse_dsn) as conn:
            exists = conn.execute("SELECT to_regclass('monitoring.source_state')").fetchone()
            if exists and exists[0]:
                row = conn.execute(
                    "SELECT source, status, published, last_error FROM monitoring.source_state WHERE mode = 'live' "
                    "ORDER BY updated_at DESC LIMIT 1"
                ).fetchone()
        if row and row[2]:
            print(f"\nlive: {row[0]} {row[1]}, {row[2]:,} events published to Kafka")
            return
        time.sleep(3)
    sys.exit(f"no live event arrived within {timeout_s} s: {(row and row[3]) or 'the source did not connect'}\n"
             "Check the internet connection and `python -m nexusflow.stack logs ingest`. "
             "Nothing was generated in its place.")  # fmt: skip


def edit_history_in_background() -> None:
    from nexusflow.stack import DETACHED, PYTHON

    log = (DATA / "run" / "history.log").open("ab")
    env = {**os.environ, "PYTHONUTF8": "1", **LOCAL_STATE}
    subprocess.Popen(
        [str(PYTHON), "-m", "nexusflow.connectors.run", "history", "--days", "4"], cwd=ROOT, env=env, stdout=log,
        stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, creationflags=DETACHED, start_new_session=os.name != "nt",
    )  # fmt: skip


def wait_for_streaming(timeout_s: int = 1800) -> None:
    """Until Bronze, Silver and Quarantine have processed everything currently in the ingest topics."""
    import psycopg
    from confluent_kafka import TopicPartition

    from nexusflow.config import get_settings
    from nexusflow.kafka.clients import Consumer

    s = get_settings()
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": "quickstart-probe"})
    topics = ("ecommerce.activity", "ecommerce.transactions", "wiki.edits")
    ends = {
        (t, p): c.get_watermark_offsets(TopicPartition(t, p), timeout=10)[1]
        for t in topics
        for p in c.list_topics(t, timeout=10).topics[t].partitions
    }
    c.close()
    total = sum(ends.values())
    print(f"\nwaiting for Spark to process {total:,} Kafka records (Bronze, Silver, Quarantine)...", flush=True)
    deadline = time.monotonic() + timeout_s
    done: dict[str, int] = {}
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(s.warehouse_dsn) as conn:
                rows = conn.execute(
                    "SELECT DISTINCT ON (query_name) query_name, raw->'sources'->0->>'endOffset' "
                    "FROM monitoring.stream_progress WHERE query_name IN ('bronze','silver','quarantine') "
                    "ORDER BY query_name, recorded_at DESC"
                ).fetchall()
        except psycopg.errors.UndefinedTable:
            rows = []  # the streaming job creates its progress table on start
        for q, off in rows:
            o = json.loads(off) if off else {}
            done[q] = sum(int(o.get(t, {}).get(str(p), 0)) for t, p in ends)
        print(f"  processed: {done or 'starting'}", flush=True)
        if len(done) == 3 and all(v >= total for v in done.values()):
            return
        time.sleep(20)
    sys.exit(f"Spark did not catch up within {timeout_s} s; see python -m nexusflow.stack logs spark-streaming")


def admin_user() -> None:
    import psycopg

    from nexusflow.config import get_settings

    with psycopg.connect(get_settings().warehouse_dsn) as conn:
        exists = (
            conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = 'auth' AND table_name = 'users'"
            ).fetchone()
            and conn.execute("SELECT 1 FROM auth.users WHERE username = 'admin'").fetchone()
        )
    if exists:
        print("\nadmin user already exists (python -m nexusflow.api.security --help to manage users)")
        return
    password = secrets.token_urlsafe(12)
    py("-m", "nexusflow.api.security", "create-user", "admin", "--role", "admin",
       env={"NEXUSFLOW_NEW_PASSWORD": password})  # fmt: skip
    target = DATA / "quickstart-admin.txt"  # data/ is git-ignored
    target.write_text(f"username: admin\npassword: {password}\n", encoding="utf-8")
    print(f"\ncreated dashboard user 'admin'; its password is in {target} (local only, never committed)")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--synthetic", action="store_true", help="generated data, shown as SYNTHETIC")
    ap.add_argument("--no-replay", action="store_true", help="skip the public transaction datasets (about 90 MB)")
    ap.add_argument("--no-history", action="store_true", help="do not download edit history in the background")
    ap.add_argument(
        "--days", type=int, default=MIN_DAYS, help=f"with --synthetic: days of history (minimum {MIN_DAYS})"
    )
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--skip-dashboard-build", action="store_true")
    ap.add_argument("--verify", action="store_true", help="run scripts/e2e.py afterwards")
    args = ap.parse_args()
    if args.days < MIN_DAYS:
        ap.error(f"--days must be at least {MIN_DAYS}: a snapshot is labelled once 7 later days exist, "
                 "and a week is left out before validation and before the test")  # fmt: skip

    if args.verify and not args.synthetic:
        ap.error("--verify publishes generated events; use it with --synthetic")
    os.environ["DATA_MODE"] = "synthetic" if args.synthetic else "live"
    prerequisites()
    if not (ROOT / ".env").exists():
        py("scripts/init_env.py")
    py("-m", "nexusflow.stack", "fetch")
    py("-m", "nexusflow.stack", "init")
    py("-m", "nexusflow.stack", "up", "core", "streaming")
    py("-m", "nexusflow.bootstrap")
    if args.synthetic:
        synthetic_history(args.days, args.seed)
    else:
        py("-m", "nexusflow.connectors.run", "check")
        py("-m", "nexusflow.stack", "up", "sources")
        wait_for_live_events()
        if not args.no_replay and not kafka_records():  # a rerun must not publish it again
            py("-m", "nexusflow.events.publish", "--source", "replay", "--mode", "backfill")
    wait_for_streaming()
    py("-m", "orchestration.flows", "warehouse_pipeline")
    py("-m", "nexusflow.features.store", "apply")
    py("-m", "nexusflow.features.store", "materialize")
    if args.synthetic:
        py("-m", "nexusflow.ml.train_purchase")
        py("-m", "nexusflow.ml.train_fraud")
    elif not args.no_replay:
        py("-m", "nexusflow.ml.train_cards")
        py("-m", "nexusflow.ml.train_purchase")
    if not args.synthetic and not args.no_history:
        edit_history_in_background()
    start_app(args)
    return 0


def synthetic_history(days: int, seed: int) -> None:
    published = kafka_records()
    if published:  # a rerun: publishing again would add a second copy of the history
        print(f"\nhistory already in Kafka ({published:,} records): not publishing again "
              "(to start over: stack down, delete data/, rerun)")  # fmt: skip
    else:
        py("-m", "nexusflow.events.publish", "--source", "generator", "--mode", "backfill", "--days", str(days),
           "--rate", "0.14", "--seed", str(seed))  # fmt: skip


def start_app(args: argparse.Namespace) -> None:
    npm = shutil.which("npm")
    if args.skip_dashboard_build or (ROOT / "frontend" / "dist" / "index.html").exists():
        print("\ndashboard: using the existing build" if not args.skip_dashboard_build else "\ndashboard: skipped")
    elif npm:
        run(npm, "ci", "--no-fund", "--no-audit", cwd=ROOT / "frontend")
        run(npm, "run", "build", cwd=ROOT / "frontend")
    else:
        print("\nNode/npm not found: the API runs without the dashboard (install Node 20+, then npm run build)")
    py("-m", "nexusflow.stack", "up", "app")
    admin_user()

    from nexusflow.config import get_settings

    port = get_settings().api_port
    if args.synthetic:
        note = "Generated data, shown as SYNTHETIC. Add DATA_MODE=synthetic to .env before restarting services."
    elif args.no_history:
        note = "Live. For the edit model: python -m nexusflow.connectors.run history --days 4"
    else:
        note = ("Live. The edit history downloads in the background for some hours (data/run/history.log). When it is\n"
                "  done: python -m orchestration.flows warehouse_pipeline, then python -m nexusflow.ml.train_edits;\n"
                "  from then on every live edit is scored.")  # fmt: skip
    print(f"""
NexusFlow is running locally. {note}
  dashboard   http://127.0.0.1:{port}   (user admin; password in data/quickstart-admin.txt)
  API docs    http://127.0.0.1:{port}/docs
  status      python -m nexusflow.stack status
  stop        python -m nexusflow.stack down
""")
    if args.verify:
        py("scripts/e2e.py", "--events", "3000", "--skip-training")


if __name__ == "__main__":
    raise SystemExit(main())
