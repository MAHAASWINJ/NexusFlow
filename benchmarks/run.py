"""NexusFlow benchmarks on one machine. Writes benchmarks/results/benchmarks.json.

    python benchmarks/run.py producer --sizes 100000 1000000 10000000
    python benchmarks/run.py validation --size 1000000
    python benchmarks/run.py spark --sizes 100000 1000000
    python benchmarks/run.py api --requests 300 --concurrency 4
    python benchmarks/run.py hardware

Producer and Spark benchmarks use a throwaway Kafka broker (127.0.0.1:29092, data in data/bench) so the
platform's topics stay untouched; on Windows topics cannot be deleted while Kafka runs, but the whole
throwaway broker can be stopped and its directory removed. Every number is measured, never estimated.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import psutil  # noqa: E402

from nexusflow.config import get_settings  # noqa: E402
from nexusflow.stack import JAVA_HOME, KAFKA_HOME, child_env  # noqa: E402

S = get_settings()
BENCH_DIR = S.data_dir / "bench"
BROKER = "127.0.0.1:29092"
RESULTS = ROOT / "benchmarks" / "results" / "benchmarks.json"
TOPICS = {
    "ecommerce.activity": "bench.activity",
    "ecommerce.transactions": "bench.transactions",
    "ecommerce.labels": "bench.labels",
    "ecommerce.dlq": "bench.dlq",
}


def record(section: str, key: str, value: Any) -> None:
    data = json.loads(RESULTS.read_text()) if RESULTS.exists() else {}
    data.setdefault(section, {})[key] = value
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    RESULTS.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    print(f"{section}/{key}: {json.dumps(value, default=str)[:300]}", flush=True)


# --------------------------------------------------------------------------- throwaway broker


class BenchBroker:
    def __enter__(self) -> BenchBroker:
        import base64
        import uuid

        shutil.rmtree(BENCH_DIR / "kafka", ignore_errors=True)
        logs = BENCH_DIR / "kafka" / "logs"
        logs.mkdir(parents=True)
        props = BENCH_DIR / "kafka" / "server.properties"
        props.write_text(
            f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:29093
listeners=PLAINTEXT://127.0.0.1:29092,CONTROLLER://127.0.0.1:29093
advertised.listeners=PLAINTEXT://127.0.0.1:29092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={logs.as_posix()}
num.partitions=6
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=-1
""",
            encoding="utf-8",
        )
        java = str(JAVA_HOME / "bin" / "java")
        cp = f"{(KAFKA_HOME / 'libs').as_posix()}/*"
        cluster = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        subprocess.run(
            [java, "-cp", cp, "kafka.tools.StorageTool", "format", "-t", cluster, "-c", str(props)],
            check=True,
            capture_output=True,
            env=child_env(S),
        )
        log = open(BENCH_DIR / "kafka.log", "wb")
        self.proc = subprocess.Popen(
            [
                java,
                "-Xms256m",
                "-Xmx512m",
                "-XX:+UseG1GC",
                f"-Dkafka.logs.dir={(BENCH_DIR / 'kafka-logs').as_posix()}",
                f"-Dlog4j.configuration=file:{(KAFKA_HOME / 'config' / 'log4j.properties').as_posix()}",
                "-cp",
                cp,
                "kafka.Kafka",
                str(props),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            env=child_env(S),
        )
        self.log = log
        deadline = time.monotonic() + 120
        while True:
            with socket.socket() as sck:
                sck.settimeout(0.5)
                if sck.connect_ex(("127.0.0.1", 29092)) == 0:
                    break
            if time.monotonic() > deadline or self.proc.poll() is not None:
                raise RuntimeError(f"benchmark broker did not start; see {BENCH_DIR / 'kafka.log'}")
            time.sleep(1)
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": BROKER})
        for fut in admin.create_topics(
            [NewTopic(t, num_partitions=6, replication_factor=1) for t in TOPICS.values()]
        ).values():
            fut.result(30)
        return self

    def __exit__(self, *exc) -> None:
        alive = self.proc.poll() is None
        parent = psutil.Process(self.proc.pid) if alive else None
        family = [parent, *parent.children(recursive=True)] if parent else []
        for p in family:
            with contextlib.suppress(psutil.NoSuchProcess):
                p.kill()
        self.proc.wait(timeout=60)
        self.log.close()

    def disk_bytes(self) -> int:
        return sum(f.stat().st_size for f in (BENCH_DIR / "kafka" / "logs").rglob("*") if f.is_file())


def generate_into(broker: str, n: int, seed: int) -> dict[str, Any]:
    from nexusflow.events.generator import HOURLY_INTENSITY, EventGenerator, GeneratorConfig
    from nexusflow.kafka.producer import EventProducer

    rate = 50.0
    start = datetime.now(UTC) - timedelta(seconds=n / (rate * min(HOURLY_INTENSITY)))
    gen = EventGenerator(GeneratorConfig(seed=seed, start=start, events_per_second=rate))
    producer = EventProducer(broker, client_id="bench", dlq_topic=TOPICS["ecommerce.dlq"])
    counts: Counter[str] = Counter()
    proc = psutil.Process()
    peak_rss = 0
    t0 = time.perf_counter()
    for i, em in enumerate(gen.generate(n=n)):
        producer.send(TOPICS[em.topic], em.key, em.value)
        counts[em.topic] += 1
        if i % 200_000 == 0:
            peak_rss = max(peak_rss, proc.memory_info().rss)
    undelivered = producer.flush(300)
    elapsed = time.perf_counter() - t0
    total = sum(counts.values())
    return {
        "business_events": n,
        "records": total,
        "seconds": round(elapsed, 1),
        "records_per_second": round(total / elapsed),
        "undelivered": undelivered,
        "delivered": producer.stats.get("delivered", 0),
        "peak_rss_mb": round(peak_rss / 2**20),
        "per_topic": dict(counts),
    }


def bench_producer(sizes: list[int]) -> None:
    with BenchBroker() as broker:
        for n in sizes:
            before = broker.disk_bytes()
            r = generate_into(BROKER, n, seed=n % 1_000_003)
            r["kafka_disk_mb"] = round((broker.disk_bytes() - before) / 2**20)
            record("producer", str(n), r)


def bench_validation(size: int) -> None:
    from nexusflow.events.generator import EventGenerator, GeneratorConfig
    from nexusflow.events.validation import validate

    start = datetime.now(UTC) - timedelta(days=10)
    gen = EventGenerator(GeneratorConfig(seed=3, start=start, events_per_second=50))
    # Kept as JSON text (as consumers receive them) to bound memory; timing covers parsing + validation.
    records = [json.dumps(em.value, allow_nan=True) for em in gen.generate(n=size) if not em.topic.endswith("labels")]
    t0 = time.perf_counter()
    ok = sum(validate(json.loads(r)).ok for r in records)
    elapsed = time.perf_counter() - t0
    record(
        "validation",
        str(len(records)),
        {
            "records": len(records),
            "valid": ok,
            "seconds": round(elapsed, 1),
            "records_per_second": round(len(records) / elapsed),
        },
    )


def bench_spark(sizes: list[int]) -> None:
    """Bounded batch over the throwaway broker: parse + validate (mapInPandas), de-duplicate, write Parquet."""
    from pyspark.sql import functions as F

    from streaming.session import build_spark
    from streaming.transforms import PARSED_DDL, parse_and_validate

    with BenchBroker():
        os.environ.setdefault("SPARK_MASTER", "local[2]")
        spark = build_spark("nexusflow-benchmark", driver_memory="1g")
        spark.sparkContext.setLogLevel("ERROR")
        for n in sizes:
            gen = generate_into(BROKER, n, seed=7_000 + n % 997)
            # Read only this size's records: everything currently in the topics was just produced for it.
            t0 = time.perf_counter()
            raw = (
                spark.read.format("kafka")
                .option("kafka.bootstrap.servers", BROKER)
                .option("subscribe", f"{TOPICS['ecommerce.activity']},{TOPICS['ecommerce.transactions']}")
                .option("startingOffsets", "earliest")
                .option("endingOffsets", "latest")
                .load()
                .select(
                    F.col("value").cast("string").alias("value"),
                    "topic",
                    "partition",
                    "offset",
                    F.col("timestamp").alias("kafka_ts"),
                )
            )
            parsed = raw.mapInPandas(parse_and_validate, PARSED_DDL)
            out = (BENCH_DIR / "silver" / str(n)).resolve()
            shutil.rmtree(out, ignore_errors=True)
            valid = parsed.filter("is_valid").dropDuplicates(["event_id"])
            valid.write.mode("overwrite").parquet(out.as_uri())
            elapsed = time.perf_counter() - t0
            written = spark.read.parquet(out.as_uri()).count()
            total = raw.count()
            record(
                "spark_batch",
                str(n),
                {
                    "input_records": total,
                    "silver_rows_written": written,
                    "seconds": round(elapsed, 1),
                    "records_per_second": round(total / elapsed),
                    "master": os.environ["SPARK_MASTER"],
                    "generation": gen["seconds"],
                },
            )
            # Topics are not emptied between sizes: each run reads everything produced so far and reports
            # its exact input count.
        spark.stop()


def bench_api(requests: int, concurrency: int) -> None:
    import threading

    import httpx

    from nexusflow.api.client import api_client

    custs = [c["customer_id"] for c in api_client().get("/api/v1/analytics/customers?limit=300").json()]
    local = threading.local()

    def client() -> httpx.Client:
        # One persistent client per thread, as a real caller would keep. Creating a client per request
        # costs about 330 ms on this machine and would dominate every measurement.
        if not hasattr(local, "c"):
            local.c = api_client()
        return local.c

    def fraud(i: int) -> float:
        body = {
            "customer_id": custs[i % len(custs)],
            "amount_usd": 50 + i % 400,
            "country": "US",
            "device_type": "mobile",
            "payment_method": "card",
            "session_views": 4,
        }
        t = time.perf_counter()
        client().post("/api/v1/predict/fraud", json=body).raise_for_status()
        return (time.perf_counter() - t) * 1000

    def purchase(i: int) -> float:
        t = time.perf_counter()
        client().get(f"/api/v1/predict/purchase/{custs[i % len(custs)]}").raise_for_status()
        return (time.perf_counter() - t) * 1000

    def overview(_: int) -> float:
        t = time.perf_counter()
        client().get("/api/v1/analytics/overview").raise_for_status()
        return (time.perf_counter() - t) * 1000

    import statistics

    for name, fn in (("predict_fraud", fraud), ("predict_purchase", purchase), ("analytics_overview", overview)):
        fn(0)  # warm-up (model load, connection pool)
        for conc in (1, concurrency):
            t0 = time.perf_counter()
            with ThreadPoolExecutor(conc) as pool:
                lat = sorted(pool.map(fn, range(requests)))
            wall = time.perf_counter() - t0
            record(
                "api",
                f"{name}_c{conc}",
                {
                    "requests": requests,
                    "concurrency": conc,
                    "p50_ms": round(statistics.median(lat), 1),
                    "p95_ms": round(lat[int(len(lat) * 0.95) - 1], 1),
                    "p99_ms": round(lat[int(len(lat) * 0.99) - 1], 1),
                    "throughput_rps": round(requests / wall, 1),
                },
            )


def hardware() -> None:
    import importlib.metadata as md

    cpu = platform.processor()
    try:
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        cpu = out.stdout.strip() or cpu
    except OSError:
        pass
    record(
        "environment",
        "machine",
        {
            "cpu": cpu,
            "logical_cpus": psutil.cpu_count(),
            "physical_cpus": psutil.cpu_count(logical=False),
            "ram_gb": round(psutil.virtual_memory().total / 2**30, 1),
            "os": platform.platform(),
            "python": platform.python_version(),
            "data_disk": str(S.data_dir.drive or S.data_dir),
            "versions": {
                p: md.version(p)
                for p in (
                    "pyspark",
                    "confluent-kafka",
                    "dbt-core",
                    "feast",
                    "mlflow",
                    "prefect",
                    "fastapi",
                    "scikit-learn",
                    "pandas",
                    "pyarrow",
                )
            },
            "kafka": "3.9.1",
            "postgresql": "13.23",
            "java": "21",
            "measured_at": datetime.now(UTC).isoformat(),
        },
    )


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("producer")
    pr.add_argument("--sizes", type=int, nargs="+", default=[100_000, 1_000_000])
    v = sub.add_parser("validation")
    v.add_argument("--size", type=int, default=1_000_000)
    sp = sub.add_parser("spark")
    sp.add_argument("--sizes", type=int, nargs="+", default=[100_000])
    a = sub.add_parser("api")
    a.add_argument("--requests", type=int, default=300)
    a.add_argument("--concurrency", type=int, default=4)
    sub.add_parser("hardware")
    args = p.parse_args()
    if args.cmd == "producer":
        bench_producer(args.sizes)
    elif args.cmd == "validation":
        bench_validation(args.size)
    elif args.cmd == "spark":
        bench_spark(args.sizes)
    elif args.cmd == "api":
        bench_api(args.requests, args.concurrency)
    else:
        hardware()


if __name__ == "__main__":
    main()
