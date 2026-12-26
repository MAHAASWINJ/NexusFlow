"""Configuration comparisons on one machine. Writes benchmarks/results/comparisons.json.

    python benchmarks/compare.py kafka --records 200000 --repeats 3      # 1 vs 3 brokers x acks=1 vs acks=all
    python benchmarks/compare.py spark --records 300000 --repeats 3      # local[1] / local[2] / standalone
    python benchmarks/compare.py failover --repeats 3                    # leader election and ISR recovery

Every configuration runs ``--repeats`` times on the same input. The report gives the median and the
min-max range, never a single best run. CPU and memory of the processes under test are sampled every
0.5 s. The 3-broker cluster and the Spark standalone cluster come from the distributed profile
(``python -m nexusflow.stack up kafka-cluster`` / ``spark-cluster``); the single broker is the
throwaway benchmark broker of ``benchmarks/run.py``. All brokers and workers share this one machine,
so the comparisons show the cost of replication and coordination, not the gains of more hardware.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import statistics
import sys
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import psutil  # noqa: E402
from run import BROKER, TOPICS, BenchBroker, generate_into  # noqa: E402  (benchmarks/run.py, next to this file)

from nexusflow.config import get_settings  # noqa: E402
from nexusflow.stack import CLUSTER_BROKERS, SERVICES, cluster_bootstrap  # noqa: E402

S = get_settings()
RESULTS = ROOT / "benchmarks" / "results" / "comparisons.json"


def save(section: str, value: Any) -> None:
    data = json.loads(RESULTS.read_text()) if RESULTS.exists() else {}
    data[section] = value
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    RESULTS.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")


def summary(values: list[float]) -> dict[str, float]:
    return {"median": round(statistics.median(values), 2), "min": round(min(values), 2), "max": round(max(values), 2)}


def pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(p / 100 * len(s)))]


class Sampler:
    """CPU (% of one core) and resident memory of a set of process trees, every 0.5 s."""

    def __init__(self, pids: list[int]) -> None:
        self.roots = [psutil.Process(p) for p in pids]
        self.cpu: list[float] = []
        self.rss: list[float] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _procs(self) -> list[psutil.Process]:
        out = []
        for r in self.roots:
            with contextlib.suppress(psutil.NoSuchProcess):
                out += [r, *r.children(recursive=True)]
        return out

    def _run(self) -> None:
        procs = self._procs()
        for p in procs:
            with contextlib.suppress(psutil.NoSuchProcess):
                p.cpu_percent(None)
        while not self._stop.wait(0.5):
            cpu = rss = 0.0
            for p in self._procs():
                with contextlib.suppress(psutil.NoSuchProcess):
                    cpu += p.cpu_percent(None)
                    rss += p.memory_info().rss
            self.cpu.append(cpu)
            self.rss.append(rss / 2**20)

    def __enter__(self) -> Sampler:
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join()

    def result(self) -> dict[str, float]:
        if not self.cpu:
            return {}
        return {
            "cpu_pct_mean": round(statistics.mean(self.cpu)),
            "cpu_pct_peak": round(max(self.cpu)),
            "rss_mb_peak": round(max(self.rss)),
        }


def machine() -> dict[str, Any]:
    vm = psutil.virtual_memory()
    return {
        "logical_cpus": psutil.cpu_count(),
        "ram_gb": round(vm.total / 2**30, 1),
        "free_ram_gb_at_start": round(vm.available / 2**30, 2),
        "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }


def stack_pids(names: list[str]) -> list[int]:
    pids = []
    for n in names:
        proc = SERVICES[n].process(S)
        if proc is None:
            raise SystemExit(f"{n} is not running (python -m nexusflow.stack up {n})")
        pids.append(proc.pid)
    return pids


# --------------------------------------------------------------------------- Kafka


def sample_records(n_events: int) -> list[tuple[str, str, bytes]]:
    from nexusflow.events.generator import EventGenerator, GeneratorConfig

    gen = EventGenerator(GeneratorConfig(seed=11, events_per_second=50.0))
    out = []
    for em in gen.generate(n=n_events):  # serialized as EventProducer does; unserializable faults are skipped
        with contextlib.suppress(ValueError, TypeError):
            out.append((em.topic, em.key, json.dumps(em.value, allow_nan=False).encode()))
    return out


def ensure_topic(bootstrap: str, name: str, replication: int) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if name in admin.list_topics(timeout=15).topics:
        return
    config = {"min.insync.replicas": str(max(1, replication - 1))}
    admin.create_topics([NewTopic(name, num_partitions=6, replication_factor=replication, config=config)])[name].result(
        60
    )
    time.sleep(3)  # let every broker learn the new partitions


def produce_run(bootstrap: str, topic: str, records: list[tuple[str, str, bytes]], acks: str) -> dict[str, Any]:
    from confluent_kafka import Producer

    p = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": acks == "all",  # idempotence requires acks=all
            "acks": acks,
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.size": 131072,
            "delivery.timeout.ms": 120000,
        }
    )
    latencies: list[float] = []
    errors = [0]

    def make_cb(t_sent: float):
        def cb(err, _msg) -> None:
            if err:
                errors[0] += 1
            else:
                latencies.append(time.perf_counter() - t_sent)

        return cb

    t0 = time.perf_counter()
    for _, key, value in records:
        while True:
            try:
                p.produce(topic, key=key, value=value, on_delivery=make_cb(time.perf_counter()))
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    left = p.flush(180)
    elapsed = time.perf_counter() - t0
    ms = [x * 1000 for x in latencies]
    return {
        "records": len(records),
        "seconds": round(elapsed, 2),
        "records_per_second": round(len(records) / elapsed),
        "delivery_ms_p50": round(pct(ms, 50), 1),
        "delivery_ms_p99": round(pct(ms, 99), 1),
        "errors": errors[0],
        "undelivered": left,
    }


def bench_kafka(n_events: int, repeats: int) -> None:
    records = sample_records(n_events)
    print(f"{len(records):,} records from {n_events:,} business events", flush=True)
    out: dict[str, Any] = {"machine": machine(), "records": len(records), "repeats": repeats, "configs": {}}
    run_id = uuid.uuid4().hex[:6]
    targets = []
    cluster_pids = stack_pids([f"kafka-{n}" for n in CLUSTER_BROKERS])
    with BenchBroker() as single:
        ensure_topic(BROKER, f"cmp.{run_id}", 1)
        targets.append(("1 broker, RF 1", BROKER, f"cmp.{run_id}", [single.proc.pid]))
        cluster_topic = "cmp.cluster"  # reused across runs: on Windows topics are never deleted
        ensure_topic(cluster_bootstrap(), cluster_topic, 3)
        targets.append(("3 brokers, RF 3, min.insync 2", cluster_bootstrap(), cluster_topic, cluster_pids))
        for label, bootstrap, topic, pids in targets:
            for acks in ("1", "all"):
                runs = []
                for i in range(repeats):
                    with Sampler(pids) as smp:
                        r = produce_run(bootstrap, topic, records, acks)
                    r.update(smp.result())
                    runs.append(r)
                    print(f"{label:32} acks={acks:3} run {i + 1}: {r}", flush=True)
                out["configs"][f"{label} | acks={acks}"] = {
                    "runs": runs,
                    "records_per_second": summary([r["records_per_second"] for r in runs]),
                    "delivery_ms_p50": summary([r["delivery_ms_p50"] for r in runs]),
                    "delivery_ms_p99": summary([r["delivery_ms_p99"] for r in runs]),
                    "broker_cpu_pct_mean": summary([r.get("cpu_pct_mean", 0) for r in runs]),
                    "broker_rss_mb_peak": summary([r.get("rss_mb_peak", 0) for r in runs]),
                    "errors": sum(r["errors"] + r["undelivered"] for r in runs),
                }
    save("kafka", out)


# --------------------------------------------------------------------------- Spark


def spark_run(master: str, coalesce: bool, label: str) -> dict[str, Any]:
    from pyspark.sql import functions as F

    from streaming.session import build_spark
    from streaming.transforms import PARSED_DDL, parse_and_validate

    os.environ["SPARK_MASTER"] = master
    spark = build_spark(f"cmp-{label}", master=master, driver_memory="1g")
    spark.sparkContext.setLogLevel("ERROR")
    pids = [os.getpid()]
    if master.startswith("spark://"):
        pids += stack_pids(["spark-worker-1", "spark-worker-2"])
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", f"{TOPICS['ecommerce.activity']},{TOPICS['ecommerce.transactions']}")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select(F.col("value").cast("string").alias("value"), "topic", "partition", "offset",
                F.col("timestamp").alias("kafka_ts"))
    )  # fmt: skip
    if coalesce:  # as the streaming job does (ADR 0008)
        raw = raw.coalesce(spark.sparkContext.defaultParallelism)
    out = (S.data_dir / "bench" / "cmp" / label.replace("[", "").replace("]", "").replace("/", "_")).resolve()
    with Sampler(pids) as smp:
        t0 = time.perf_counter()
        valid = raw.mapInPandas(parse_and_validate, PARSED_DDL).filter("is_valid").dropDuplicates(["event_id"])
        valid.write.mode("overwrite").parquet(out.as_uri())
        elapsed = time.perf_counter() - t0
    total = raw.count()
    written = spark.read.parquet(out.as_uri()).count()
    parallelism = spark.sparkContext.defaultParallelism
    spark.stop()
    return {
        "input_records": total,
        "silver_rows": written,
        "seconds": round(elapsed, 1),
        "records_per_second": round(total / elapsed),
        "default_parallelism": parallelism,
        **smp.result(),
    }


def bench_spark(n_events: int, repeats: int, masters: list[str]) -> None:
    out: dict[str, Any] = {"machine": machine(), "repeats": repeats, "configs": {}}
    configs = [(m, True) for m in masters]
    if "local[2]" in masters:
        configs.append(("local[2]", False))
    with BenchBroker():
        gen = generate_into(BROKER, n_events, seed=4242)
        out["input"] = {"business_events": n_events, "records": gen["records"]}
        for master, coalesce in configs:
            label = f"{master}{'' if coalesce else ' without coalesce'}"
            runs = []
            for i in range(repeats):
                r = spark_run(master, coalesce, f"{label}-{i}")
                runs.append(r)
                print(f"{label:28} run {i + 1}: {r}", flush=True)
            out["configs"][label] = {
                "runs": runs,
                "seconds": summary([r["seconds"] for r in runs]),
                "records_per_second": summary([r["records_per_second"] for r in runs]),
                "cpu_pct_mean": summary([r.get("cpu_pct_mean", 0) for r in runs]),
                "rss_mb_peak": summary([r.get("rss_mb_peak", 0) for r in runs]),
            }
            save("spark", out)


# --------------------------------------------------------------------------- failover


def bench_failover(repeats: int) -> None:
    """Kill the leader of partition 0 under a steady acks=all load; time the election and the ISR rejoin."""
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient

    from nexusflow.stack import start, stop

    bootstrap = cluster_bootstrap()
    topic = "cmp.failover"
    ensure_topic(bootstrap, topic, 3)
    admin = AdminClient({"bootstrap.servers": bootstrap})

    def partitions():
        return admin.list_topics(topic, timeout=10).topics[topic].partitions

    runs = []
    for i in range(repeats):
        victim = partitions()[0].leader
        latencies: list[float] = []
        errors = [0]
        stop_flag = threading.Event()

        def load(stop_flag=stop_flag, errors=errors, latencies=latencies) -> None:
            p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all", "linger.ms": 5})
            while not stop_flag.is_set():
                sent = time.perf_counter()

                def cb(err, _m, sent=sent) -> None:
                    if err:
                        errors[0] += 1
                    else:
                        latencies.append((time.perf_counter() - sent) * 1000)

                p.produce(topic, value=b"x" * 200, on_delivery=cb)
                p.poll(0)
                time.sleep(0.001)
            p.flush(120)

        t = threading.Thread(target=load)
        t.start()
        time.sleep(5)
        before = len(latencies)
        killed = time.perf_counter()
        stop(f"kafka-{victim}", S)
        while True:  # a new leader for partition 0
            try:
                leader = partitions()[0].leader
            except Exception:
                leader = -1
            if leader not in (-1, victim):
                break
            time.sleep(0.1)
        elected = time.perf_counter() - killed
        time.sleep(5)
        stop_flag.set()
        t.join()
        during = latencies[before:]
        restarted = time.perf_counter()
        start(f"kafka-{victim}", S)
        while not all(len(p.isrs) == 3 for p in partitions().values()):
            time.sleep(0.5)
        rejoined = time.perf_counter() - restarted
        r = {
            "victim": victim,
            "leader_elected_s": round(elected, 2),
            "isr_full_after_restart_s": round(rejoined, 1),
            "max_delivery_ms_around_kill": round(max(during), 0) if during else None,
            "acked_in_10s_around_kill": len(during),
            "errors": errors[0],
        }
        runs.append(r)
        print(f"failover run {i + 1}: {r}", flush=True)
        time.sleep(10)
    save(
        "failover",
        {
            "machine": machine(),
            "runs": runs,
            "leader_elected_s": summary([r["leader_elected_s"] for r in runs]),
            "isr_full_after_restart_s": summary([r["isr_full_after_restart_s"] for r in runs]),
            "max_delivery_ms_around_kill": summary([r["max_delivery_ms_around_kill"] or 0 for r in runs]),
            "errors": sum(r["errors"] for r in runs),
        },
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    k = sub.add_parser("kafka")
    k.add_argument("--records", type=int, default=100_000, help="business events (records are about 1.3x this)")
    k.add_argument("--repeats", type=int, default=3)
    sp = sub.add_parser("spark")
    sp.add_argument("--records", type=int, default=200_000, help="business events")
    sp.add_argument("--repeats", type=int, default=3)
    sp.add_argument("--masters", nargs="+", default=["local[1]", "local[2]", "spark://127.0.0.1:17077"])
    f = sub.add_parser("failover")
    f.add_argument("--repeats", type=int, default=3)
    args = ap.parse_args()
    if args.cmd == "kafka":
        bench_kafka(args.records, args.repeats)
    elif args.cmd == "spark":
        bench_spark(args.records, args.repeats, args.masters)
    else:
        bench_failover(args.repeats)


if __name__ == "__main__":
    main()
