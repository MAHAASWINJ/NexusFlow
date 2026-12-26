"""Run the NexusFlow platform natively on one machine (replaces Docker Compose).

    python -m nexusflow.stack init                 # one-time: PostgreSQL cluster, Kafka storage, Spark shim
    python -m nexusflow.stack up [group|service]   # default group: core (postgres, kafka)
    python -m nexusflow.stack down [group|service] # default: everything
    python -m nexusflow.stack status
    python -m nexusflow.stack logs <service>

Groups: core (postgres, kafka), streaming (spark-streaming), orchestration (prefect, flows), app (api),
all. Services run as detached background processes; their logs and PID files live in data/run.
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

from nexusflow.config import ROOT, Settings, get_settings

KAFKA_HOME = ROOT / "tools" / "kafka"
PG_BIN_CANDIDATES = (
    [Path(os.environ["PG_BIN"])]
    if os.environ.get("PG_BIN")
    else [Path(r"C:\Program Files\PostgreSQL") / v / "bin" for v in ("17", "16", "15", "14", "13")]
)
JAVA_HOME = Path(os.environ.get("JAVA_HOME", r"C:\Program Files\Java\jdk-21"))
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


PROMETHEUS_HOME = ROOT / "tools" / "prometheus" / "prometheus-3.17.0.windows-amd64"
GRAFANA_HOME = ROOT / "tools" / "grafana" / "grafana-13.4.1"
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
}
GROUPS = {
    "core": ["postgres", "kafka"],
    "streaming": ["spark-streaming"],
    "orchestration": ["prefect", "flows"],
    "app": ["api"],
    "observability": ["prometheus", "grafana"],
}
GROUPS["all"] = [n for g in ("core", "streaming", "orchestration", "app") for n in GROUPS[g]]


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
        )
    print(f"postgres: cluster initialized in {pgdata}")


def init_kafka(s: Settings) -> None:
    if not (KAFKA_HOME / "libs").is_dir():
        raise SystemExit(f"Kafka not found in {KAFKA_HOME}; see docs/runbook.md (download step)")
    props = kafka_properties(s)
    if (s.data_dir / "kafka" / "logs" / "meta.properties").exists():
        print("kafka: storage already formatted")
        return
    cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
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


def fetch_spark_jars() -> None:
    """Download the Spark Kafka connector jars from Maven Central, verified against Maven's SHA-1 files."""
    import hashlib
    import urllib.request

    from streaming.session import SPARK_JARS, SPARK_JARS_DIR

    SPARK_JARS_DIR.mkdir(parents=True, exist_ok=True)
    for rel in SPARK_JARS:
        target = SPARK_JARS_DIR / Path(rel).name
        if target.exists():
            continue
        url = "https://repo1.maven.org/maven2/" + rel
        with urllib.request.urlopen(url + ".sha1", timeout=60) as r:
            expected = r.read().decode().split()[0].lower()
        with urllib.request.urlopen(url, timeout=300) as r:
            data = r.read()
        actual = hashlib.sha1(data).hexdigest()
        if actual != expected:
            raise SystemExit(f"checksum mismatch for {url}: expected {expected}, got {actual}")
        target.write_bytes(data)
        print(f"spark: fetched {target.name} (sha1 verified)")


def init(s: Settings) -> None:
    for d in ("lake", "checkpoints", "mlartifacts", "tmp", "run", "prefect"):
        (s.data_dir / d).mkdir(parents=True, exist_ok=True)
    init_postgres(s)
    init_kafka(s)
    build_shim(s)
    fetch_spark_jars()


# --------------------------------------------------------------------------- up / down


def start(name: str, s: Settings) -> None:
    svc = SERVICES[name]
    if svc.running(s):
        print(f"{name}: already running")
        return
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
        with log.open("ab") as out:
            proc = subprocess.Popen(
                cmd,
                cwd=ROOT,
                env={**child_env(s), **(svc.env(s) if svc.env else {})},
                stdout=out,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                creationflags=DETACHED,
                close_fds=True,
            )
        svc.pid_file(s).write_text(str(proc.pid))
    if svc.port:
        deadline = time.monotonic() + svc.ready_timeout
        while not port_open(svc.port):
            if time.monotonic() > deadline or not svc.running(s):
                raise SystemExit(f"{name}: did not become ready on port {svc.port}; see {log}")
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
    if args.cmd == "init":
        init(s)
    elif args.cmd == "up":
        for name in resolve(args.targets):
            start(name, s)
    elif args.cmd == "down":
        for name in reversed(resolve(args.targets)):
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
