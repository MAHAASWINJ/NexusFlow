"""Run the NexusFlow platform natively on one machine (replaces Docker Compose).

    python -m nexusflow.stack fetch                # one-time: Kafka (+ --observability, --storage, --secrets), verified
    python -m nexusflow.stack init                 # one-time: PostgreSQL cluster, Kafka storage, Spark shim
    python -m nexusflow.stack up [group|service]   # default group: core (postgres, kafka)
    python -m nexusflow.stack down [group|service] # default: everything
    python -m nexusflow.stack status
    python -m nexusflow.stack logs <service>

Groups: core (postgres, kafka), streaming (spark-streaming), sources (ingest), webhooks (webhook-receiver, the
only one to expose through a tunnel), orchestration (prefect, flows), app (api), all (these except webhooks).
Optional: observability (prometheus, grafana), logs (loki, log-shipper), storage (seaweedfs, an S3-compatible
object store), secrets (openbao), shop (a local WooCommerce); and the distributed profile: kafka-cluster
(kafka-1..3, RF 3, min.insync.replicas 2), spark-cluster (spark-master, spark-worker-1..2), distributed (both).
Services run as detached background processes; their logs and PID files live in data/run.
Long-running Python services are wrapped in a supervisor that restarts them after a crash (the
equivalent of a container restart policy).
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import psutil

from nexusflow import housekeeping, secret_store, shop
from nexusflow.config import ROOT, Settings, get_settings
from nexusflow.tls import client_context

KAFKA_HOME = ROOT / "tools" / "kafka"
PG_VERSIONS = ("17", "16", "15", "14", "13")
PG_BIN_CANDIDATES = (
    [Path(os.environ["PG_BIN"])]
    if os.environ.get("PG_BIN")
    else [
        *(Path(r"C:\Program Files\PostgreSQL") / v / "bin" for v in PG_VERSIONS),  # Windows installer
        *(Path(f"/usr/lib/postgresql/{v}/bin") for v in PG_VERSIONS),  # Debian, Ubuntu
        *(Path(f"/usr/pgsql-{v}/bin") for v in PG_VERSIONS),  # RHEL, Fedora (PGDG)
        *(Path(f"/opt/homebrew/opt/postgresql@{v}/bin") for v in PG_VERSIONS),  # macOS, Homebrew (Apple silicon)
        *(Path(f"/usr/local/opt/postgresql@{v}/bin") for v in PG_VERSIONS),  # macOS, Homebrew (Intel)
        Path("/Applications/Postgres.app/Contents/Versions/latest/bin"),
    ]
)


def find_java_home() -> Path:
    """JAVA_HOME if set; else the JDK behind `java` on PATH; else a JDK in a standard location (17+)."""
    exe = "java.exe" if os.name == "nt" else "java"

    def ok(home: Path) -> bool:
        return (home / "bin" / exe).is_file()

    if os.environ.get("JAVA_HOME"):
        return Path(os.environ["JAVA_HOME"])
    candidates: list[Path] = []
    java = shutil.which("java")
    if java:  # skips launcher shims such as Oracle's javapath, whose parent is not a JDK
        candidates.append(Path(java).resolve().parent.parent)
    if sys.platform == "darwin":
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            out = subprocess.run(["/usr/libexec/java_home", "-v", "17+"], capture_output=True, text=True, timeout=10)
            candidates.append(Path(out.stdout.strip()))
    roots = (
        [
            Path(r"C:\Program Files\Java"),
            Path(r"C:\Program Files\Eclipse Adoptium"),
            Path(r"C:\Program Files\Microsoft"),
        ]
        if os.name == "nt"
        else [Path("/usr/lib/jvm"), Path("/Library/Java/JavaVirtualMachines")]
    )
    for root in roots:
        if root.is_dir():
            for d in sorted(root.iterdir(), reverse=True):  # newest version first
                candidates += [d, d / "Contents" / "Home"]
    for home in candidates:
        if ok(home):
            return home
    return Path(r"C:\Program Files\Java\jdk-21") if os.name == "nt" else Path("/usr/lib/jvm/default-java")


JAVA_HOME = find_java_home()
SHIM_SRC = ROOT / "infra" / "hadoop-windows" / "src"
SHIM_JAR = ROOT / "infra" / "hadoop-windows" / "build" / "nexusflow-hadoop-windows.jar"
PYTHON = Path(sys.executable)
# sys.platform (not os.name) so type checkers on Linux skip the Windows-only flags.
if sys.platform == "win32":
    DETACHED = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW
else:
    DETACHED = 0


def run_dir(s: Settings) -> Path:
    d = s.data_dir / "run"
    d.mkdir(parents=True, exist_ok=True)
    return d


def child_env(s: Settings) -> dict[str, str]:
    """Environment for every service: temp files, Java, Python and Prefect state on the data drive."""
    tmp = s.data_dir / "tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.update(
        TEMP=str(tmp),
        TMP=str(tmp),
        JAVA_HOME=str(JAVA_HOME),
        PYSPARK_PYTHON=str(PYTHON),
        PYSPARK_DRIVER_PYTHON=str(PYTHON),
        PYTHONUTF8="1",
        PYTHONPATH=str(ROOT),
        PREFECT_HOME=str(s.data_dir / "prefect"),
        PREFECT_API_URL=f"http://127.0.0.1:{s.prefect_port}/api",
        PREFECT_SERVER_ANALYTICS_ENABLED="false",
        PREFECT_UI_URL=f"http://127.0.0.1:{s.prefect_port}",
    )
    return env


def port_open(port: int, host: str = "127.0.0.1") -> bool:
    with socket.socket() as sock:
        sock.settimeout(0.5)
        return sock.connect_ex((host, port)) == 0


def pg_bin(tool: str) -> str:
    for d in PG_BIN_CANDIDATES:
        exe = d / f"{tool}.exe" if os.name == "nt" else d / tool
        if exe.exists():
            return str(exe)
    found = shutil.which(tool)
    if not found:
        raise RuntimeError(f"PostgreSQL tool {tool} not found; set PG_BIN to PostgreSQL's bin directory")
    return found


# --------------------------------------------------------------------------- services


@dataclass
class Service:
    name: str
    port: int | None
    command: Callable[[Settings], list[str]] | None = None  # None: managed by its own tool (pg_ctl)
    supervised: bool = False
    ready_timeout: int = 90
    depends: list[str] = field(default_factory=list)
    env: Callable[[Settings], dict[str, str]] | None = None  # extra environment for the process
    # Quorum members cannot serve until a majority runs: start them all, then wait (see ``up``).
    quorum: bool = False

    def pid_file(self, s: Settings) -> Path:
        return run_dir(s) / f"{self.name}.pid"

    def log_file(self, s: Settings) -> Path:
        return run_dir(s) / f"{self.name}.log"

    def process(self, s: Settings) -> psutil.Process | None:
        try:
            pid = int(self.pid_file(s).read_text())
            p = psutil.Process(pid)
            return p if p.is_running() and p.status() != psutil.STATUS_ZOMBIE else None
        except (FileNotFoundError, ValueError, psutil.NoSuchProcess):
            return None

    def running(self, s: Settings) -> bool:
        if self.name == "postgres":
            return port_open(self.port or 0)
        return self.process(s) is not None


def kafka_command(s: Settings) -> list[str]:
    java = str(JAVA_HOME / "bin" / ("java.exe" if os.name == "nt" else "java"))
    return [
        java,
        "-Xms256m",
        "-Xmx384m",
        "-XX:+UseG1GC",
        "-XX:MaxGCPauseMillis=20",
        "-Djava.awt.headless=true",
        f"-Dlog4j.configuration=file:{(KAFKA_HOME / 'config' / 'log4j.properties').as_posix()}",
        f"-Dkafka.logs.dir={(run_dir(s) / 'kafka-logs').as_posix()}",
        f"-Djava.io.tmpdir={(s.data_dir / 'tmp').as_posix()}",
        "-cp",
        f"{(KAFKA_HOME / 'libs').as_posix()}/*",
        "kafka.Kafka",
        str(kafka_properties(s)),
    ]


# --------------------------------------------------------------------------- distributed profile
# Three KRaft brokers (each also a controller, so the metadata quorum survives one failure) and a Spark
# standalone master with two workers, all on this machine. Separate processes, ports and storage: this
# exercises replication, leader failover and executor loss, not the capacity of several machines.

CLUSTER_BROKERS = (1, 2, 3)
SPARK_MASTER_PORT, SPARK_MASTER_UI = 17077, 18080
SPARK_WORKERS = (1, 2)


def broker_port(node: int) -> int:
    return 19092 + 100 * node  # 19192, 19292, 19392; the controller listens on the next port


def cluster_bootstrap() -> str:
    return ",".join(f"127.0.0.1:{broker_port(n)}" for n in CLUSTER_BROKERS)


def cluster_dir(s: Settings) -> Path:
    return s.data_dir / "cluster"


def java_exe() -> str:
    return str(JAVA_HOME / "bin" / ("java.exe" if os.name == "nt" else "java"))


def kafka_cluster_properties(s: Settings, node: int) -> Path:
    path = cluster_dir(s) / f"kafka-{node}" / "server.properties"
    path.parent.mkdir(parents=True, exist_ok=True)
    port = broker_port(node)
    voters = ",".join(f"{n}@127.0.0.1:{broker_port(n) + 1}" for n in CLUSTER_BROKERS)
    path.write_text(
        f"""# Generated by nexusflow.stack: broker {node} of the 3-node KRaft cluster (distributed profile).
process.roles=broker,controller
node.id={node}
controller.quorum.voters={voters}
listeners=PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{port + 1}
advertised.listeners=PLAINTEXT://127.0.0.1:{port}
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={(path.parent / "logs").as_posix()}
num.partitions=6
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
auto.create.topics.enable=false
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
log.retention.hours=24
num.network.threads=2
num.io.threads=2
group.initial.rebalance.delay.ms=0
""",
        encoding="utf-8",
    )
    return path


def kafka_cluster_command(node: int) -> Callable[[Settings], list[str]]:
    def command(s: Settings) -> list[str]:
        return [
            java_exe(),
            "-Xms128m",
            "-Xmx256m",
            "-XX:+UseG1GC",
            "-Djava.awt.headless=true",
            f"-Dlog4j.configuration=file:{(KAFKA_HOME / 'config' / 'log4j.properties').as_posix()}",
            f"-Dkafka.logs.dir={(cluster_dir(s) / f'kafka-{node}' / 'server-logs').as_posix()}",
            f"-Djava.io.tmpdir={(s.data_dir / 'tmp').as_posix()}",
            "-cp",
            f"{(KAFKA_HOME / 'libs').as_posix()}/*",
            "kafka.Kafka",
            str(kafka_cluster_properties(s, node)),
        ]

    return command


def format_cluster_broker(s: Settings, node: int) -> None:
    """Format a cluster broker's storage once, with the cluster id shared by all three."""
    props = kafka_cluster_properties(s, node)
    if (props.parent / "logs" / "meta.properties").exists():
        return
    id_file = cluster_dir(s) / "cluster.id"
    if not id_file.exists():
        id_file.write_text(new_cluster_id(), encoding="utf-8")
    log4j = (KAFKA_HOME / "config" / "tools-log4j.properties").as_posix()
    subprocess.run(
        [java_exe(), "-cp", f"{(KAFKA_HOME / 'libs').as_posix()}/*", f"-Dlog4j.configuration=file:{log4j}",
         "kafka.tools.StorageTool", "format", "-t", id_file.read_text(encoding="utf-8").strip(), "-c", str(props)],
        check=True,
        env=child_env(s),
        stdout=subprocess.DEVNULL,
    )  # fmt: skip
    print(f"kafka-{node}: storage formatted")


def set_aside_unidentified_partitions(s: Settings, node: int) -> None:
    """Windows workaround for a hard-killed cluster broker, applied while it is stopped.

    A partition killed before Kafka wrote its ``partition.metadata`` (topic id) is treated as stray on the
    next start, and Kafka renames its directory to ``*-stray``. On Windows that rename fails while the
    broker holds the files open, and the broker then shuts down its whole log directory. Doing the same
    move before the start avoids that; the replica is fetched again from the partition's leader (the
    cluster topics are replicated 3 times). Directories are moved, never deleted.
    """
    logs = cluster_dir(s) / f"kafka-{node}" / "logs"
    if os.name != "nt" or not logs.is_dir():
        return
    for d in logs.iterdir():
        if (
            d.is_dir()
            and "-" in d.name
            and not d.name.startswith("__cluster_metadata")
            and not d.name.endswith("-stray")
            and not (d / "partition.metadata").exists()
        ):
            target = cluster_dir(s) / f"kafka-{node}" / "set-aside" / f"{d.name}.{int(time.time())}"
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(d), str(target))
            print(f"kafka-{node}: set aside {d.name} (no topic id after a hard kill; re-replicated from its leader)")


def spark_home() -> Path:
    import pyspark

    return Path(pyspark.__file__).parent


def spark_env(s: Settings) -> dict[str, str]:
    # Workers start executors from SPARK_HOME (pyspark's bundled jars); executors start Python workers
    # with PYSPARK_PYTHON (this venv), so pandas UDFs run on the workers as they do in local mode.
    # SPARK_SCALA_VERSION: pyspark ships jars but no build tree, which the executor launcher otherwise looks for.
    return {"SPARK_HOME": str(spark_home()), "SPARK_SCALA_VERSION": "2.13", "SPARK_LOCAL_IP": "127.0.0.1"}


def spark_master_command(s: Settings) -> list[str]:
    return [
        java_exe(), "-Xmx256m", "-cp", f"{(spark_home() / 'jars').as_posix()}/*",
        "org.apache.spark.deploy.master.Master",
        "--host", "127.0.0.1", "--port", str(SPARK_MASTER_PORT), "--webui-port", str(SPARK_MASTER_UI),
    ]  # fmt: skip


def spark_worker_command(n: int) -> Callable[[Settings], list[str]]:
    def command(s: Settings) -> list[str]:
        work = cluster_dir(s) / f"spark-worker-{n}"
        work.mkdir(parents=True, exist_ok=True)
        return [
            java_exe(), "-Xmx256m", "-cp", f"{(spark_home() / 'jars').as_posix()}/*",
            "org.apache.spark.deploy.worker.Worker", f"spark://127.0.0.1:{SPARK_MASTER_PORT}",
            "--host", "127.0.0.1", "--port", str(SPARK_MASTER_PORT + 100 + n), "--webui-port", str(SPARK_MASTER_UI + n),
            "--cores", "1", "--memory", "1g", "--work-dir", str(work),
        ]  # fmt: skip

    return command


def _tool_dir(name: str) -> Path:
    """tools/<name>/<name>-<version>[.<os>-<arch>] as unpacked by `stack fetch --observability`."""
    found = sorted((ROOT / "tools" / name).glob(f"{name}-*"))
    return found[-1] if found else ROOT / "tools" / name / f"{name}-not-fetched"


PROMETHEUS_HOME = _tool_dir("prometheus")
GRAFANA_HOME = _tool_dir("grafana")
OBSERVABILITY = ROOT / "infra" / "observability"


def prometheus_command(s: Settings) -> list[str]:
    exe = PROMETHEUS_HOME / ("prometheus.exe" if os.name == "nt" else "prometheus")
    return [
        str(exe),
        f"--config.file={OBSERVABILITY / 'prometheus.yml'}",
        f"--storage.tsdb.path={s.data_dir / 'prometheus'}",
        "--storage.tsdb.retention.time=7d",
        "--web.listen-address=127.0.0.1:19090",
    ]


def grafana_command(s: Settings) -> list[str]:
    exe = GRAFANA_HOME / "bin" / ("grafana.exe" if os.name == "nt" else "grafana")
    return [str(exe), "server", f"--homepath={GRAFANA_HOME}"]


def grafana_env(s: Settings) -> dict[str, str]:
    data = s.data_dir / "grafana"
    password = s.grafana_admin_password.get_secret_value() if s.grafana_admin_password else ""
    if not password:
        raise SystemExit("set GRAFANA_ADMIN_PASSWORD in .env before starting Grafana")
    return {
        "GF_SERVER_HTTP_ADDR": "127.0.0.1",
        "GF_SERVER_HTTP_PORT": "13000",
        "GF_PATHS_DATA": str(data),
        "GF_PATHS_LOGS": str(data / "logs"),
        "GF_PATHS_PLUGINS": str(data / "plugins"),
        "GF_PATHS_PROVISIONING": str(OBSERVABILITY / "grafana" / "provisioning"),
        "GF_SECURITY_ADMIN_USER": "admin",
        "GF_SECURITY_ADMIN_PASSWORD": password,
        "GF_USERS_ALLOW_SIGN_UP": "false",
        "GF_AUTH_ANONYMOUS_ENABLED": "false",
        "GF_ANALYTICS_REPORTING_ENABLED": "false",
        "GF_ANALYTICS_CHECK_FOR_UPDATES": "false",
        "GF_NEWS_NEWS_FEED_ENABLED": "false",
        "GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH": str(
            OBSERVABILITY / "grafana" / "dashboards" / "nexusflow-platform.json"
        ),
    }


def tool_exe(name: str) -> Path:
    """The single-file programs of TOOLS: tools/<name>/<version>/<program>."""
    tool = TOOLS[name]
    return ROOT / "tools" / name / tool.version / (tool.program + (".exe" if os.name == "nt" else ""))


def _fetched(name: str, option: str) -> str:
    exe = tool_exe(name)
    if not exe.exists():
        raise SystemExit(f"{name} is not installed; run: python -m nexusflow.stack fetch {option}")
    return str(exe)


def loki_command(s: Settings) -> list[str]:
    return [
        _fetched("loki", "--observability"),
        f"-config.file={OBSERVABILITY / 'loki.yml'}",
        "-config.expand-env=true",
    ]


SEAWEED_PORT = 18333


def seaweedfs_command(s: Settings) -> list[str]:
    """One SeaweedFS process with its S3 API on 127.0.0.1:18333 and the credentials from the settings."""
    import json

    exe = _fetched("seaweedfs", "--storage")
    if not (s.s3_access_key and s.s3_secret_key):
        raise SystemExit("set S3_ACCESS_KEY and S3_SECRET_KEY in .env before starting the object store")
    home = s.data_dir / "seaweedfs"
    (home / "volumes").mkdir(parents=True, exist_ok=True)
    keys = {"accessKey": s.s3_access_key.get_secret_value(), "secretKey": s.s3_secret_key.get_secret_value()}
    identity = {"name": "nexusflow", "credentials": [keys], "actions": ["Admin", "Read", "Write", "List", "Tagging"]}
    config = home / "s3.json"
    config.write_text(json.dumps({"identities": [identity]}), encoding="utf-8")
    config.chmod(0o600)
    return [
        exe, "-logtostderr=true", "server", f"-dir={home / 'volumes'}", "-ip=127.0.0.1", "-ip.bind=127.0.0.1",
        "-master.port=19333", "-volume.port=18380", "-filer=true", "-filer.port=18388", "-s3=true",
        f"-s3.port={SEAWEED_PORT}", f"-s3.config={config}", "-master.volumeSizeLimitMB=1024", "-volume.max=200",
        "-volume.minFreeSpace=5",  # percent: stop accepting data before the drive is full
    ]  # fmt: skip


def role_env(s: Settings, role: str) -> dict[str, str]:
    """The service's own database login, once its password is configured (nexusflow/warehouse/roles.py)."""
    from nexusflow.warehouse.roles import service_env

    return service_env(s, role)


SERVICES: dict[str, Service] = {
    "postgres": Service("postgres", 15432),
    "kafka": Service("kafka", 19092, kafka_command, ready_timeout=120),
    "spark-streaming": Service(
        "spark-streaming",
        None,
        lambda s: [str(PYTHON), "-m", "streaming.jobs.stream_events"],
        supervised=True,
        depends=["postgres", "kafka"],
    ),
    "ingest": Service(  # the configured live source (DATA_MODE, DATA_SOURCE)
        "ingest",
        None,
        lambda s: [str(PYTHON), "-m", "nexusflow.connectors.run", "live"],
        supervised=True,
        depends=["postgres", "kafka"],
    ),
    "webhook-receiver": Service(  # signed webhooks only; see nexusflow/api/receiver.py
        "webhook-receiver",
        18010,
        lambda s: [
            str(PYTHON),
            "-m",
            "uvicorn",
            "nexusflow.api.receiver:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(s.receiver_port),
            "--no-access-log",
        ],
        supervised=True,
        depends=["postgres", "kafka"],
        env=lambda s: role_env(s, "nexusflow_receiver"),
    ),
    "prefect": Service(
        "prefect",
        14200,
        lambda s: [
            str(PYTHON),
            "-m",
            "prefect",
            "server",
            "start",
            "--host",
            "127.0.0.1",
            "--port",
            str(s.prefect_port),
        ],
        ready_timeout=180,
    ),
    "flows": Service(
        "flows",
        None,
        lambda s: [str(PYTHON), "-m", "orchestration.serve"],
        supervised=True,
        depends=["postgres", "prefect"],
    ),
    "api": Service(
        "api",
        18000,
        lambda s: [
            str(PYTHON),
            "-m",
            "uvicorn",
            "nexusflow.api.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(s.api_port),
        ],
        supervised=True,
        depends=["postgres"],
        env=lambda s: role_env(s, "nexusflow_api"),
    ),
    "prometheus": Service("prometheus", 19090, lambda s: prometheus_command(s), ready_timeout=60),
    "grafana": Service(
        "grafana",
        13000,
        lambda s: grafana_command(s),
        ready_timeout=120,
        depends=["prometheus"],
        env=lambda s: grafana_env(s),
    ),
    "loki": Service(
        "loki", 13100, loki_command, ready_timeout=60, env=lambda s: {"LOKI_DATA": (s.data_dir / "loki").as_posix()}
    ),
    "log-shipper": Service(
        "log-shipper",
        18020,
        lambda s: [str(PYTHON), "-m", "nexusflow.monitoring.log_shipper"],
        supervised=True,
        depends=["loki"],
    ),
    "seaweedfs": Service("seaweedfs", SEAWEED_PORT, seaweedfs_command, ready_timeout=60),
    "shop": Service(  # a local WooCommerce; see nexusflow/shop.py
        "shop", shop.PORT, shop.command, supervised=True, depends=["webhook-receiver"]
    ),
    "openbao": Service(
        "openbao",
        secret_store.PORT,
        lambda s: [_fetched("openbao", "--secrets"), "server", f"-config={secret_store.server_config(s.data_dir)}"],
        ready_timeout=60,
    ),
    **{
        f"kafka-{n}": Service(f"kafka-{n}", broker_port(n), kafka_cluster_command(n), ready_timeout=120, quorum=True)
        for n in CLUSTER_BROKERS
    },
    "spark-master": Service("spark-master", SPARK_MASTER_PORT, spark_master_command, env=spark_env),
    **{
        f"spark-worker-{n}": Service(
            f"spark-worker-{n}",
            SPARK_MASTER_PORT + 100 + n,
            spark_worker_command(n),
            depends=["spark-master"],
            env=spark_env,
        )
        for n in SPARK_WORKERS
    },
}
GROUPS = {
    "core": ["postgres", "kafka"],
    "streaming": ["spark-streaming"],
    "sources": ["ingest"],
    "webhooks": ["webhook-receiver"],
    "orchestration": ["prefect", "flows"],
    "app": ["api"],
    "observability": ["prometheus", "grafana"],
    "logs": ["loki", "log-shipper"],
    "storage": ["seaweedfs"],
    "secrets": ["openbao"],
    "shop": ["shop"],
    "kafka-cluster": [f"kafka-{n}" for n in CLUSTER_BROKERS],
    "spark-cluster": ["spark-master", *(f"spark-worker-{n}" for n in SPARK_WORKERS)],
}
GROUPS["distributed"] = GROUPS["kafka-cluster"] + GROUPS["spark-cluster"]
GROUPS["all"] = [n for g in ("core", "streaming", "sources", "orchestration", "app") for n in GROUPS[g]]


def resolve(targets: list[str]) -> list[str]:
    names: list[str] = []
    for t in targets:
        for n in GROUPS.get(t, [t]):
            if n not in SERVICES:
                raise SystemExit(f"unknown service or group: {t}")
            if n not in names:
                names.append(n)
    return names


# --------------------------------------------------------------------------- init


def kafka_properties(s: Settings) -> Path:
    path = s.data_dir / "kafka" / "server.properties"
    logs = (s.data_dir / "kafka" / "logs").as_posix()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"""# Generated by nexusflow.stack: single-node KRaft broker + controller.
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={logs}
num.partitions=6
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
min.insync.replicas=1
log.retention.hours=168
num.network.threads=2
num.io.threads=4
group.initial.rebalance.delay.ms=0
""",
        encoding="utf-8",
    )
    return path


def init_postgres(s: Settings) -> None:
    pgdata = s.data_dir / "postgres"
    if (pgdata / "PG_VERSION").exists():
        print("postgres: cluster already initialized")
        return
    pgdata.parent.mkdir(parents=True, exist_ok=True)
    pwfile = s.data_dir / "tmp" / f"pw-{secrets.token_hex(4)}"
    pwfile.parent.mkdir(parents=True, exist_ok=True)
    pwfile.write_text(s.postgres_password.get_secret_value(), encoding="utf-8")
    try:
        subprocess.run(
            [
                pg_bin("initdb"),
                "-D",
                str(pgdata),
                "-U",
                s.postgres_user,
                f"--pwfile={pwfile}",
                "-A",
                "scram-sha-256",
                "-E",
                "UTF8",
                "--locale=C",
            ],
            check=True,
            env=child_env(s),
            stdout=subprocess.DEVNULL,
        )
    finally:
        pwfile.unlink(missing_ok=True)
    with (pgdata / "postgresql.conf").open("a", encoding="utf-8") as conf:
        conf.write(
            f"\n# NexusFlow (nexusflow.stack)\nport = {s.postgres_port}\nlisten_addresses = '127.0.0.1'\n"
            "shared_buffers = 64MB\nwork_mem = 8MB\nmax_connections = 80\n"
            "logging_collector = off\ntimezone = 'UTC'\n"
            # TCP only. Debian and Ubuntu builds default to /var/run/postgresql, which only the postgres
            # system user can write, so a cluster owned by a normal user would not start there.
            "unix_socket_directories = ''\n"
        )
    print(f"postgres: cluster initialized in {pgdata}")


def new_cluster_id() -> str:
    """A random Kafka cluster id. Never starts with "-": Kafka's own tool would read that as an option and fail."""
    while True:
        value = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        if not value.startswith("-"):
            return value


def init_kafka(s: Settings) -> None:
    if not (KAFKA_HOME / "libs").is_dir():
        raise SystemExit(f"Kafka not found in {KAFKA_HOME}; run `python -m nexusflow.stack fetch` first")
    props = kafka_properties(s)
    if (s.data_dir / "kafka" / "logs" / "meta.properties").exists():
        print("kafka: storage already formatted")
        return
    cluster_id = new_cluster_id()
    cmd = kafka_command(s)
    java, cp = cmd[0], cmd[cmd.index("-cp") + 1]
    log4j = (KAFKA_HOME / "config" / "tools-log4j.properties").as_posix()
    subprocess.run(
        [
            java,
            "-cp",
            cp,
            f"-Dlog4j.configuration=file:{log4j}",
            "kafka.tools.StorageTool",
            "format",
            "-t",
            cluster_id,
            "-c",
            str(props),
        ],
        check=True,
        env=child_env(s),
        stdout=subprocess.DEVNULL,
    )
    print(f"kafka: storage formatted (cluster id {cluster_id})")


def build_shim(s: Settings) -> None:
    if os.name != "nt":
        return
    src = SHIM_SRC / "nexusflow" / "hadoop" / "WindowsLocalFileSystem.java"
    if SHIM_JAR.exists() and SHIM_JAR.stat().st_mtime >= src.stat().st_mtime:
        print("spark: Windows file-system shim up to date")
        return
    import pyspark

    jars = Path(pyspark.__file__).parent / "jars"
    classes = SHIM_JAR.parent / "classes"
    shutil.rmtree(classes, ignore_errors=True)
    classes.mkdir(parents=True)
    subprocess.run(
        [
            str(JAVA_HOME / "bin" / "javac"),
            "--release",
            "17",
            "-nowarn",
            "-cp",
            f"{jars.as_posix()}/*",
            "-d",
            str(classes),
            str(src),
        ],
        check=True,
    )
    subprocess.run([str(JAVA_HOME / "bin" / "jar"), "cf", str(SHIM_JAR), "-C", str(classes), "."], check=True)
    print(f"spark: built {SHIM_JAR.name}")


def fetch_spark_jars(storage: bool = False) -> None:
    """Download the Spark Kafka connector jars from Maven Central, verified against Maven's SHA-1 files."""
    import hashlib
    import urllib.request

    from streaming.session import S3A_JARS, SPARK_JARS, SPARK_JARS_DIR

    SPARK_JARS_DIR.mkdir(parents=True, exist_ok=True)
    for rel in (*SPARK_JARS, *(S3A_JARS if storage else ())):
        target = SPARK_JARS_DIR / Path(rel).name
        if target.exists():
            continue
        url = "https://repo1.maven.org/maven2/" + rel
        with urllib.request.urlopen(url + ".sha1", timeout=60, context=client_context()) as r:
            expected = r.read().decode().split()[0].lower()
        digest, part = hashlib.sha1(), target.with_suffix(".part")
        with urllib.request.urlopen(url, timeout=300, context=client_context()) as r, part.open("wb") as out:
            while chunk := r.read(1 << 20):  # the S3 library is too large for memory
                digest.update(chunk)
                out.write(chunk)
        if digest.hexdigest() != expected:
            part.unlink()
            raise SystemExit(f"checksum mismatch for {url}: expected {expected}, got {digest.hexdigest()}")
        part.replace(target)
        print(f"spark: fetched {target.name} (sha1 verified)")


# --------------------------------------------------------------------------- fetch

KAFKA_VERSION = "3.9.1"
PROMETHEUS_VERSION = "3.17.0"
GRAFANA_VERSION = "13.4.1"


@dataclass(frozen=True)
class Tool:
    """A single-file program from a GitHub release. The SHA-256 of each archive is GitHub's digest of the asset."""

    version: str
    program: str
    path: str  # below https://github.com/
    sha256: dict[str, str]  # by <os>-<arch>


TOOLS = {
    "loki": Tool(
        "3.7.11",
        "loki",
        "grafana/loki/releases/download/v3.7.11/loki-{os}-{arch}{exe}.zip",
        {
            "windows-amd64": "25614f6ac51ffc596a699a77a37ebf6a814587565ea23eb2d4c49e3b7a71efbb",
            "linux-amd64": "85063c20203a7c1f24c2eaab3b057ae088a849118a1ee7828351785ce195af79",
            "linux-arm64": "d298898ecc1452337db75a5eef71250a541d1d18b8277730ce5987920ec8d1e3",
            "darwin-amd64": "4325b0fad6d0421346bc07b438808e2e1000da6ed2b1407dd7f64b06f97ca0e7",
            "darwin-arm64": "2d5330e71528e27b05e455f1436692f1619cffd5e66945c02c8c4a6c2e9b7c41",
        },
    ),
    "seaweedfs": Tool(
        "4.59",
        "weed",
        "seaweedfs/seaweedfs/releases/download/4.59/{os}_{arch}.{ext}",
        {
            "windows-amd64": "319d9bcf31f5b3bf011519c141a7670cb03db219240353c5a5703f72f8a94481",
            "linux-amd64": "6d4d63ecde9772b34aea4a23d159179dab050ad5d0163d2718d619c88728d8ab",
            "linux-arm64": "671fec214cf7ffcd92be414524790d726f77676e874d12f7d0f58d504456bf08",
            "darwin-amd64": "3cfc0e8a0bf0e7e3062cc178827a6ce99d1395780457c3679cd18d447030597a",
            "darwin-arm64": "a4264d3e8aacc785be75a8e1b6407724c0d9d64dd398f0ba9d02846be3cdde67",
        },
    ),
    "openbao": Tool(
        "2.7.4",
        "bao",
        "openbao/openbao/releases/download/v2.7.4/openbao_2.7.4_{os}_{arch}.{ext}",
        {
            "windows-amd64": "4d3b5085cc53e2323ff665d2146ed2920957abaec5150a7e641ca5153e768b96",
            "linux-amd64": "07da74902ea02b35acf06dd5e446e02fd8dd982f82ca06a0ae6c4e27a38d0cd4",
            "linux-arm64": "983ce6e4c9bc431d2f8767f72286bb4989859c3526ecc30c529d2c36a7c098b8",
            "darwin-amd64": "e2a123f91a24b9c068ad5709c3fc5f81b716190a7129b7ec3497a55fc746115e",
            "darwin-arm64": "b6eeaff4e61f884b497ce7eaf5324e9689747b93f5138dac9f53fdc915859791",
        },
    ),
}


def _platform() -> tuple[str, str]:
    """(os, arch) in the naming of Prometheus and Grafana releases."""
    import platform

    osname = {"win32": "windows", "darwin": "darwin"}.get(sys.platform, "linux")
    machine = platform.machine().lower()
    arch = "arm64" if machine in ("arm64", "aarch64") else "amd64"
    return osname, arch


def _download(url: str, target: Path) -> Path:
    import urllib.request

    target.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {url}", flush=True)
    with urllib.request.urlopen(url, timeout=600, context=client_context()) as r, target.open("wb") as f:
        shutil.copyfileobj(r, f, length=1 << 20)
    return target


def _text(url: str) -> str:
    import urllib.request

    with urllib.request.urlopen(url, timeout=60, context=client_context()) as r:
        return r.read().decode("utf-8", "replace")


def _verify(path: Path, algorithm: str, expected: str) -> None:
    import hashlib

    h = hashlib.new(algorithm)
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    if h.hexdigest().lower() != expected.lower():
        path.unlink(missing_ok=True)
        raise SystemExit(f"checksum mismatch for {path.name}: expected {expected}, got {h.hexdigest()}")
    print(f"{path.name}: {algorithm} verified", flush=True)


def _unpack(archive: Path, into: Path) -> None:
    import tarfile
    import zipfile

    into.mkdir(parents=True, exist_ok=True)
    if archive.name.endswith(".zip"):
        with zipfile.ZipFile(archive) as z:
            z.extractall(into)
    else:
        with tarfile.open(archive) as t:
            t.extractall(into, filter="data")  # refuses absolute paths, links out of the tree, devices


def fetch_tool(name: str) -> None:
    """Install one of TOOLS into tools/<name>/<version>."""
    tool, exe = TOOLS[name], tool_exe(name)
    if exe.exists():
        print(f"{name}: already in {exe.parent}")
        return
    osname, arch = _platform()
    sha256 = tool.sha256.get(f"{osname}-{arch}")
    if sha256 is None:
        raise SystemExit(f"{name} {tool.version} has no build for {osname}-{arch}")
    windows = osname == "windows"
    path = tool.path.format(os=osname, arch=arch, exe=".exe" if windows else "", ext="zip" if windows else "tar.gz")
    archive = ROOT / "tools" / "downloads" / f"{name}-{tool.version}-{path.rsplit('/', 1)[-1]}"
    if not archive.exists():
        _download("https://github.com/" + path, archive)
    _verify(archive, "sha256", sha256)
    staging = exe.parent.with_name(f"{tool.version}.part")
    shutil.rmtree(staging, ignore_errors=True)
    _unpack(archive, staging)
    program = next(p for p in staging.rglob("*") if p.is_file() and p.name.split("-")[0].split(".")[0] == tool.program)
    program.chmod(0o755)
    program.replace(staging / exe.name)
    staging.replace(exe.parent)
    archive.unlink()
    print(f"{name}: {tool.version} in {exe.parent}")


PHP = "php-8.3.38-nts-Win32-vs16-x64.zip"
SHOP_FILES = {  # folder below tools/shop: (addresses, SHA-256); all published by the projects themselves
    "wordpress": (
        ["https://downloads.wordpress.org/release/wordpress-7.2-no-content.zip"],
        "2ea71fdaa478332fe43545bb81dd4e5deffbd2d0eae93b511bd880d7c209c9a7",
    ),
    "wordpress/wp-content/plugins": (
        ["https://downloads.wordpress.org/plugin/woocommerce.11.4.1.zip"],
        "6070f03b539574e8f74e1fecbe46f310f8319bdc5b75e67f2c080c1f0834b478",
    ),
    "wordpress/wp-content/plugins/": (
        ["https://downloads.wordpress.org/plugin/sqlite-database-integration.3.2.1.zip"],
        "931fb6767b8296e69eb6e681725f4b194cc7faabb9b0976150553d14277bf798",
    ),
    "wordpress/wp-content/themes": (
        ["https://downloads.wordpress.org/theme/storefront.4.6.2.zip"],
        "163b5bf217dad76a823432d8c01598ab3dc3f15cbdd69067b98f5a6ddf05c1c4",
    ),
}
WP_CLI = (
    "https://github.com/wp-cli/wp-cli/releases/download/v3.0.1/wp-cli-3.0.1.phar",
    "9fa301a5a49818abc77f5a0c70656978487cefc53150c1abc3ac2562d733a161",
)
PHP_SHA256 = "609140c75d5a7af995ab350be3f5a0013940b9c36bfb5d7396ce11c94a50ca03"


def _archive(urls: list[str], sha256: str) -> Path:
    import urllib.error

    target = ROOT / "tools" / "downloads" / urls[0].rsplit("/", 1)[-1]
    if not target.exists():
        for i, url in enumerate(urls):
            try:
                _download(url, target)
                break
            except urllib.error.HTTPError:  # PHP moves a release to its archive when the next one is out
                if i == len(urls) - 1:
                    raise
    _verify(target, "sha256", sha256)
    return target


def fetch_shop() -> None:
    """PHP (Windows only), WordPress, WooCommerce, their SQLite driver, a theme and WP-CLI into tools/shop."""
    ready = shop.TOOLS / "wp-cli.phar"
    if ready.exists():
        print(f"shop: already in {shop.TOOLS}")
        return
    staging = shop.TOOLS.with_name("shop.part")
    shutil.rmtree(staging, ignore_errors=True)
    for folder, (urls, sha256) in SHOP_FILES.items():
        # WordPress's own archive has a top folder "wordpress"
        _unpack(_archive(urls, sha256), staging if folder == "wordpress" else staging / folder)
    if sys.platform == "win32":
        base = "https://windows.php.net/downloads/releases"
        _unpack(_archive([f"{base}/{PHP}", f"{base}/archives/{PHP}"], PHP_SHA256), staging / "php")
        ini = shop.PHP_INI.format(ext=(shop.TOOLS / "php" / "ext").as_posix())
        (staging / "php" / "php.ini").write_text(ini, encoding="utf-8")
    shutil.copyfile(_archive([WP_CLI[0]], WP_CLI[1]), staging / "wp-cli.phar")
    shutil.rmtree(shop.TOOLS, ignore_errors=True)
    staging.replace(shop.TOOLS)
    print(f"shop: WooCommerce in {shop.TOOLS}")


def fetch(
    observability: bool = False, storage: bool = False, secrets_store: bool = False, shop_files: bool = False
) -> None:
    """Download the third-party runtimes into tools/, each verified against its publisher's checksum."""
    cache = ROOT / "tools" / "downloads"
    if (KAFKA_HOME / "libs").is_dir():
        print(f"kafka: already in {KAFKA_HOME}")
    else:
        name = f"kafka_2.13-{KAFKA_VERSION}.tgz"
        base = f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}/{name}"
        # Apache's .sha512 file: "<name>: HEX HEX ..." (grouped, possibly across lines)
        expected = "".join(_text(base + ".sha512").split(":", 1)[1].split()).lower()
        archive = _download(base, cache / name)
        _verify(archive, "sha512", expected)
        _unpack(archive, cache / "kafka")
        shutil.rmtree(KAFKA_HOME, ignore_errors=True)
        shutil.move(str(cache / "kafka" / f"kafka_2.13-{KAFKA_VERSION}"), str(KAFKA_HOME))
        print(f"kafka: {KAFKA_VERSION} in {KAFKA_HOME}")
    fetch_spark_jars(storage)
    if storage:
        fetch_tool("seaweedfs")
    if secrets_store:
        fetch_tool("openbao")
    if shop_files:
        fetch_shop()
    if not observability:
        print("prometheus/grafana/loki: skipped (optional; add --observability)")
        return
    osname, arch = _platform()
    ext = "zip" if osname == "windows" else "tar.gz"
    if not (PROMETHEUS_HOME / ("prometheus.exe" if osname == "windows" else "prometheus")).exists():
        name = f"prometheus-{PROMETHEUS_VERSION}.{osname}-{arch}.{ext}"
        base = f"https://github.com/prometheus/prometheus/releases/download/v{PROMETHEUS_VERSION}"
        sums: dict[str, str] = {}
        for line in _text(f"{base}/sha256sums.txt").splitlines():  # "<sha256>  <file name>"
            if line.strip():
                digest, file_name = line.split()
                sums[file_name] = digest
        archive = _download(f"{base}/{name}", cache / name)
        _verify(archive, "sha256", sums[name])
        _unpack(archive, ROOT / "tools" / "prometheus")
    if not (GRAFANA_HOME / "bin").is_dir():
        name = f"grafana-{GRAFANA_VERSION}.{osname}-{arch}.{ext}"
        url = f"https://dl.grafana.com/oss/release/{name}"
        archive = _download(url, cache / name)
        _verify(archive, "sha256", _text(url + ".sha256").split()[0])
        _unpack(archive, ROOT / "tools" / "grafana")
    fetch_tool("loki")
    print("prometheus, grafana and loki: ready")


def init(s: Settings) -> None:
    for d in ("lake", "checkpoints", "mlartifacts", "tmp", "run", "prefect"):
        (s.data_dir / d).mkdir(parents=True, exist_ok=True)
    init_postgres(s)
    init_kafka(s)
    build_shim(s)
    fetch_spark_jars()


# --------------------------------------------------------------------------- up / down


def start(name: str, s: Settings, wait: bool = True) -> None:
    svc = SERVICES[name]
    if svc.running(s):
        print(f"{name}: already running")
        return
    if name.startswith("kafka-"):
        format_cluster_broker(s, int(name.removeprefix("kafka-")))
        set_aside_unidentified_partitions(s, int(name.removeprefix("kafka-")))
    for dep in svc.depends:
        if not SERVICES[dep].running(s):
            raise SystemExit(f"{name} needs {dep}; start it first (python -m nexusflow.stack up {dep})")
    log = svc.log_file(s)
    if name == "postgres":
        # All standard handles redirected: the server inherits them, and an inherited pipe would keep the
        # caller's shell waiting for as long as PostgreSQL runs.
        subprocess.run(
            [pg_bin("pg_ctl"), "start", "-D", str(s.data_dir / "postgres"), "-l", str(log), "-w", "-t", "60"],
            check=True,
            env=child_env(s),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        ensure_databases(s)
    else:
        cmd = [str(PYTHON), "-m", "nexusflow.stack", "supervise", name] if svc.supervised else svc.command(s)  # type: ignore[misc]
        with housekeeping.open_log(log) as out:
            proc = subprocess.Popen(
                cmd,
                cwd=ROOT,
                env={**child_env(s), **(svc.env(s) if svc.env else {})},
                stdout=out,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                creationflags=DETACHED,
                start_new_session=os.name != "nt",  # POSIX: outlive the terminal, like DETACHED on Windows
                close_fds=True,
            )
        svc.pid_file(s).write_text(str(proc.pid))
    if wait:
        wait_ready(name, s)


def wait_ready(name: str, s: Settings) -> None:
    svc = SERVICES[name]
    if svc.port:
        deadline = time.monotonic() + svc.ready_timeout
        while not port_open(svc.port):
            if time.monotonic() > deadline or not svc.running(s):
                raise SystemExit(f"{name}: did not become ready on port {svc.port}; see {svc.log_file(s)}")
            time.sleep(1)
    print(f"{name}: started" + (f" on 127.0.0.1:{svc.port}" if svc.port else ""))


def stop(name: str, s: Settings) -> None:
    svc = SERVICES[name]
    if name == "postgres":
        if svc.running(s):
            subprocess.run(
                [pg_bin("pg_ctl"), "stop", "-D", str(s.data_dir / "postgres"), "-m", "fast", "-w"],
                check=False,
                env=child_env(s),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            print("postgres: stopped")
        return
    proc = svc.process(s)
    if proc is None:
        svc.pid_file(s).unlink(missing_ok=True)
        return
    # Windows has no SIGTERM for console-less processes: the tree is terminated. Kafka recovers its logs
    # on the next start and Spark resumes from its checkpoints (both verified; see docs/runbook.md).
    family = [proc, *proc.children(recursive=True)]
    for p in reversed(family):
        with contextlib.suppress(psutil.NoSuchProcess):
            p.kill()
    psutil.wait_procs(family, timeout=30)
    svc.pid_file(s).unlink(missing_ok=True)
    print(f"{name}: stopped")


def ensure_databases(s: Settings) -> None:
    import psycopg

    with psycopg.connect(s.dsn("postgres"), autocommit=True) as conn:
        existing = {r[0] for r in conn.execute("SELECT datname FROM pg_database")}
        for db in (s.postgres_db, s.mlflow_db):
            if db not in existing:
                conn.execute(f'CREATE DATABASE "{db}" OWNER "{s.postgres_user}"')
                print(f"postgres: created database {db}")
    from nexusflow.warehouse import roles

    if made := roles.apply(s):
        print(f"postgres: roles ready ({', '.join(made)})")


def supervise(name: str, s: Settings) -> None:
    """Run a service in the foreground and restart it after a crash, backing off up to 60 s."""
    svc = SERVICES[name]
    backoff = 5
    while True:
        started = time.monotonic()
        print(f"[supervisor] starting {name}", flush=True)
        code = subprocess.call(svc.command(s), cwd=ROOT, env=child_env(s))  # type: ignore[misc]
        ran = time.monotonic() - started
        backoff = 5 if ran > 300 else min(backoff * 2, 60)
        print(f"[supervisor] {name} exited with {code} after {ran:.0f}s; restarting in {backoff}s", flush=True)
        time.sleep(backoff)


def status(s: Settings) -> None:
    for name, svc in SERVICES.items():
        proc = svc.process(s) if name != "postgres" else None
        mem = ""
        if proc:
            rss = sum(p.memory_info().rss for p in [proc, *proc.children(recursive=True)] if p.is_running())
            mem = f"  {rss / 2**20:,.0f} MB"
        state = "running" if svc.running(s) else "stopped"
        port = f"127.0.0.1:{svc.port}" if svc.port else ""
        print(f"{name:<16} {state:<8} {port:<16}{mem}")


def main() -> None:
    p = argparse.ArgumentParser(prog="python -m nexusflow.stack")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init")
    fe = sub.add_parser("fetch", help="download Kafka (and the optional tools below), verified")
    fe.add_argument("--observability", action="store_true", help="also Prometheus, Grafana and Loki")
    fe.add_argument("--storage", action="store_true", help="also SeaweedFS and Spark's S3 jars (about 750 MB)")
    fe.add_argument("--secrets", action="store_true", help="also OpenBao")
    fe.add_argument("--shop", action="store_true", help="also a local WooCommerce shop, with PHP on Windows")
    up = sub.add_parser("up")
    up.add_argument("targets", nargs="*", default=["core"])
    down = sub.add_parser("down")
    down.add_argument("targets", nargs="*", default=["all"])
    sub.add_parser("status")
    logs = sub.add_parser("logs")
    logs.add_argument("service")
    logs.add_argument("-n", type=int, default=40)
    sv = sub.add_parser("supervise")
    sv.add_argument("service")
    args = p.parse_args()
    s = get_settings()
    if args.cmd == "fetch":
        fetch(args.observability, args.storage, args.secrets, args.shop)
    elif args.cmd == "init":
        init(s)
    elif args.cmd == "up":
        housekeeping.run(s)
        pending = []
        for name in resolve(args.targets):
            quorum = SERVICES[name].quorum and not SERVICES[name].running(s)
            start(name, s, wait=not quorum)
            if quorum:
                pending.append(name)
        for name in pending:
            wait_ready(name, s)
    elif args.cmd == "down":
        # "all" means everything that may be running, also what `up all` does not start.
        targets = list(SERVICES) if args.targets == ["all"] else args.targets
        for name in reversed(resolve(targets)):
            stop(name, s)
    elif args.cmd == "status":
        status(s)
    elif args.cmd == "logs":
        lines = SERVICES[args.service].log_file(s).read_text(encoding="utf-8", errors="replace").splitlines()
        print("\n".join(lines[-args.n :]))
    elif args.cmd == "supervise":
        supervise(args.service, s)


if __name__ == "__main__":
    main()
