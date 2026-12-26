"""Spark standalone cluster (master + 2 workers): work is spread over both, and survives losing a worker.

Each task runs Python (a pandas UDF), so this also checks that executors on the workers start this
project's interpreter, as the streaming job needs.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.request

import pytest

from nexusflow.stack import SPARK_MASTER_UI
from tests.distributed.conftest import wait_for

pytestmark = pytest.mark.distributed
EXPECTED = sum(range(400_000))


def master_state() -> dict:
    with urllib.request.urlopen(f"http://127.0.0.1:{SPARK_MASTER_UI}/json/", timeout=10) as r:
        return json.load(r)


def alive_workers() -> int:
    return sum(w["state"] == "ALIVE" for w in master_state()["workers"])


@pytest.fixture(scope="module")
def spark(spark_cluster):
    from streaming.session import build_spark

    wait_for(lambda: alive_workers() >= 2, 60, "two alive workers")
    session = build_spark("distributed-test", master=spark_cluster, driver_memory="512m")
    yield session
    session.stop()


def slow_sum(spark, partitions: int, seconds: float) -> int:
    def work(batches):
        import pandas as pd

        for b in batches:
            time.sleep(seconds)
            yield pd.DataFrame({"s": [int(b["id"].sum())], "host": [os.getpid()]})

    df = spark.range(0, 400_000, numPartitions=partitions).mapInPandas(work, "s long, host long")
    return int(df.groupBy().sum("s").collect()[0][0])


def executors(spark) -> int:
    """Live executors, not counting the driver."""
    return spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1


def test_job_uses_both_workers(spark):
    wait_for(lambda: executors(spark) >= 2, 120, "an executor on each worker")
    assert slow_sum(spark, 8, 0) == EXPECTED
    running = [a for a in master_state()["activeapps"] if a["name"] == "distributed-test"]
    assert running and running[0]["cores"] == 2


def test_losing_a_worker_mid_job_still_gives_the_right_answer(spark, cluster):
    wait_for(lambda: executors(spark) >= 2, 120, "an executor on each worker")
    result: dict = {}

    def run():
        try:
            result["value"] = slow_sum(spark, 16, 2.0)
        except Exception as exc:  # surfaced by the assertion below
            result["error"] = exc

    t0 = time.monotonic()
    job = threading.Thread(target=run)
    job.start()
    time.sleep(12)  # tasks are running on both executors
    cluster.kill("spark-worker-2")
    killed = time.monotonic() - t0
    job.join(timeout=600)
    try:
        assert not job.is_alive(), "job did not finish within 10 minutes"
        assert "error" not in result, result.get("error")
        assert result["value"] == EXPECTED
        dead = [w for w in master_state()["workers"] if w["state"] != "ALIVE"]
        assert dead, "the master never noticed the lost worker"
        print(f"worker killed {killed:.0f} s into the job; job finished after {time.monotonic() - t0:.0f} s")
    finally:
        cluster.start("spark-worker-2")
    wait_for(lambda: alive_workers() >= 2, 120, "the worker to re-register")
