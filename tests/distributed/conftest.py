"""Fixtures for the distributed profile: a 3-broker Kafka cluster and a Spark standalone cluster.

Two ways to run the same tests:

    NEXUSFLOW_CLUSTER=native   (default) python -m nexusflow.stack up distributed   # Windows or Linux processes
    NEXUSFLOW_CLUSTER=compose  docker compose -f deploy/compose/distributed.yml up -d

Nodes are killed and restarted through ``Cluster``, so the tests do not care which one runs.
"""

from __future__ import annotations

import os
import socket
import subprocess
import time

import pytest

from nexusflow.stack import SPARK_MASTER_PORT, broker_port, cluster_bootstrap

MODE = os.environ.get("NEXUSFLOW_CLUSTER", "native")
COMPOSE_FILE = os.path.join(os.path.dirname(__file__), "..", "..", "deploy", "compose", "distributed.yml")


def port_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


class Cluster:
    """Kill and restart nodes by service name (kafka-1, spark-worker-2, ...)."""

    def kill(self, name: str) -> None:
        if MODE == "compose":
            subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "kill", name], check=True, capture_output=True)
            return
        from nexusflow.config import get_settings
        from nexusflow.stack import stop

        stop(name, get_settings())  # kills the process tree: no clean shutdown

    def start(self, name: str) -> None:
        if MODE == "compose":
            subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "start", name], check=True, capture_output=True)
            return
        from nexusflow.config import get_settings
        from nexusflow.stack import start

        start(name, get_settings())


@pytest.fixture(scope="session")
def cluster() -> Cluster:
    return Cluster()


@pytest.fixture(scope="session")
def kafka_cluster() -> str:
    if not all(port_open(broker_port(n)) for n in (1, 2, 3)):
        pytest.skip("3-broker Kafka cluster not running (python -m nexusflow.stack up kafka-cluster)")
    return cluster_bootstrap()


@pytest.fixture(scope="session")
def spark_cluster() -> str:
    if not port_open(SPARK_MASTER_PORT):
        pytest.skip("Spark standalone cluster not running (python -m nexusflow.stack up spark-cluster)")
    return f"spark://127.0.0.1:{SPARK_MASTER_PORT}"


def wait_for(predicate, timeout: float, what: str, interval: float = 2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout:.0f}s waiting for {what}")
