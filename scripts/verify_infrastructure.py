"""Check the optional local services against the real programs: SeaweedFS, OpenBao, Loki and the log worker.

    python -m nexusflow.stack fetch --storage --secrets --observability
    python scripts/verify_infrastructure.py --work <empty directory>

Every server runs with its own empty data directory and generated credentials, on NexusFlow's normal ports, so stop
the platform's own first if they run: `stack down storage secrets logs`. The result is written to
<work>/infrastructure.json. Prometheus and Grafana are checked when they are running.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
results: list[dict[str, Any]] = []
SERVERS = ("seaweedfs", "openbao", "loki", "log-shipper")


def check(name: str, ok: bool, detail: object = "") -> None:
    results.append({"check": name, "ok": bool(ok), "detail": detail})
    print(f"{'ok  ' if ok else 'FAIL'} {name}  {detail}", flush=True)


def until(ready, timeout: float = 60) -> Any:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if value := ready():
                return value
        except Exception:  # the service is still starting
            pass
        time.sleep(0.5)
    return None


def get(url: str, headers: dict[str, str] | None = None) -> Any:
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=10) as r:
        return json.loads(r.read())


def object_storage(s) -> None:
    from nexusflow import objectstore, stack

    stack.start("seaweedfs", s)
    check("object store: bucket created", objectstore.init_when_ready(s))
    objectstore.probe(s)
    check("object store: write, read, delete", True)
    model = s.mlflow_artifact_root / "edits" / "model.skops"
    table = s.lake_root / "bronze" / "events" / "event_date=2026-12-28" / "part-0.parquet"
    contents = {model: os.urandom(3 * 2**20), table: os.urandom(11 * 2**20)}  # larger than one multipart part
    for path, data in contents.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    areas = list(objectstore.AREAS)
    first, again = objectstore.sync("push", areas, s), objectstore.sync("push", areas, s)
    check("object store: upload, and nothing to repeat", (len(first.transfers), len(again.transfers)) == (2, 0))
    model.unlink()
    table.unlink()
    objectstore.sync("pull", areas, s)
    check("object store: download is byte-identical", all(p.read_bytes() == d for p, d in contents.items()))
    stack.stop("seaweedfs", s)
    try:
        objectstore.probe(s)
        check("object store: an outage is reported", False)
    except objectstore.StorageError as exc:
        check("object store: an outage is reported", True, str(exc)[:90])
    stack.start("seaweedfs", s)
    model.unlink()
    recovered = until(lambda: objectstore.sync("pull", ["models"], s) and model.exists())
    check("object store: data survives a hard stop", bool(recovered) and model.read_bytes() == contents[model])
    from pydantic import SecretStr

    wrong = s.model_copy(update={"s3_secret_key": SecretStr("wrong")})
    try:
        objectstore.probe(wrong)
        check("object store: a wrong key is refused", False)
    except objectstore.StorageError as exc:
        check("object store: a wrong key is refused", "wrong" not in str(exc), str(exc)[:90])


def secret_store(s) -> None:
    from nexusflow import secret_store as vault
    from nexusflow import stack
    from nexusflow.config import Settings

    env = {k.lower(): v for k, v in os.environ.items()}
    stack.start("openbao", s)
    check("secrets: initialised once", (vault.init(env), vault.init(env)) == (True, False))
    marker = "s3cret-" + secrets.token_hex(8)
    vault.store(env, {"SHOPIFY_CLIENT_SECRET": marker, "GRAFANA_ADMIN_PASSWORD": "first"})
    vault.store(env, {"GRAFANA_ADMIN_PASSWORD": "second"})  # keeps the other entry
    os.environ["SECRETS_BACKEND"] = "openbao"
    try:
        loaded = Settings(_env_file=None)
        values = [
            x.get_secret_value() if x else None for x in (loaded.shopify_client_secret, loaded.grafana_admin_password)
        ]
        check("secrets: settings are read from OpenBao", values == [marker, "second"])
        address, token = vault._connection(env)
        try:
            vault.call(address, "POST", "secret/data/nexusflow", token, {"data": {"x": "y"}})
            check("secrets: the services' token cannot write", False)
        except vault.SecretStoreError as exc:
            check("secrets: the services' token cannot write", "403" in str(exc))
        stack.stop("openbao", s)
        try:
            Settings(_env_file=None)
            check("secrets: an outage stops the start", False)
        except vault.SecretStoreError as exc:
            check("secrets: an outage stops the start", marker not in str(exc))
        stack.start("openbao", s)
        back = until(lambda: Settings(_env_file=None).shopify_client_secret)
        check("secrets: unseals itself after a restart", bool(back) and back.get_secret_value() == marker)
    finally:
        os.environ["SECRETS_BACKEND"] = "env"
    log = stack.SERVICES["openbao"].log_file(s).read_text(encoding="utf-8", errors="replace")
    check("secrets: no value in the server's log", marker not in log and token not in log)


def logs(s) -> None:
    from nexusflow import housekeeping, stack

    def query(text: str) -> list[str]:
        q = urllib.parse.urlencode({"query": f'{{service="probe"}} |= "{text}"', "since": "1h", "limit": "50"})
        found = get(f"{s.loki_url}/loki/api/v1/query_range?{q}")["data"]["result"]
        return [line for stream in found for _, line in stream["values"]]

    probe, marker = s.data_dir / "run" / "probe.log", secrets.token_hex(6)
    stack.start("loki", s)
    check(
        "Loki: ready", until(lambda: urllib.request.urlopen(s.loki_url + "/ready", timeout=5).status == 200, 90) is True
    )
    with housekeeping.open_log(probe) as out:
        out.write(f"INFO {marker} one password=hunter2\n".encode())
        stack.start("log-shipper", s)
        check("Loki: a log line arrives", len(until(lambda: query(marker)) or []) == 1)
        check("Loki: credentials are masked", query(marker) == [f"INFO {marker} one password=***"])
        out.write(f"INFO {marker} two\n".encode())
        housekeeping.rotate(probe, 1, 2)
        out.write(f"ERROR {marker} three\n".encode())
        check(
            "Loki: lines around a rotation arrive once",
            len(until(lambda: len(query(marker)) >= 3 and query(marker)) or []) == 3,
        )
        stack.stop("loki", s)
        out.write(f"INFO {marker} four\n".encode())
        time.sleep(7)  # one round of the worker fails
        stack.start("loki", s)
        found = until(lambda: len(query(marker)) >= 4 and query(marker), 90) or []
        check(
            "Loki: lines written during an outage arrive", sum("four" in x for x in found) == 1, f"{len(found)} lines"
        )
    metrics = urllib.request.urlopen("http://127.0.0.1:18020/metrics", timeout=5).read().decode()
    check("log worker: reports its own health", "nexusflow_log_push_failures_total" in metrics)


def observability() -> None:
    from nexusflow import stack

    if stack.port_open(19090):
        targets = get("http://127.0.0.1:19090/api/v1/targets")["data"]["activeTargets"]
        api = [t for t in targets if t["labels"]["job"] == "nexusflow-api"]
        check("Prometheus: collects the platform's metrics", bool(api) and api[0]["health"] == "up")
    if stack.port_open(13000):
        check("Grafana: available", get("http://127.0.0.1:13000/api/health")["database"] == "ok")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--work", type=Path, required=True)
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    if any(args.work.iterdir()):
        raise SystemExit("--work must be empty")
    os.environ.update(
        NEXUSFLOW_DATA_DIR=str(args.work.resolve()), S3_BUCKET="nexusflow-check", S3_ACCESS_KEY="check-only",
        S3_SECRET_KEY=secrets.token_urlsafe(16), POSTGRES_PASSWORD="unused", JWT_SECRET="unused",
        SECRETS_BACKEND="env", PYTHONPATH=str(ROOT),
    )  # fmt: skip
    for name in ("OPENBAO_ADDR", "OPENBAO_TOKEN", "OPENBAO_TOKEN_FILE"):
        os.environ.pop(name, None)
    from nexusflow import stack
    from nexusflow.config import get_settings

    busy = [n for n in SERVERS if stack.port_open(stack.SERVICES[n].port or 0)]
    if busy:
        raise SystemExit(
            f"{', '.join(busy)} already run; stop them first: python -m nexusflow.stack down {' '.join(busy)}"
        )
    s = get_settings()
    for part, servers in (
        (object_storage, ["seaweedfs"]),
        (secret_store, ["openbao"]),
        (logs, ["log-shipper", "loki"]),
    ):
        try:
            part(s)
        except (Exception, SystemExit) as exc:
            check(f"{part.__name__} ran to the end", False, f"{type(exc).__name__}: {exc}")
        finally:
            for name in servers:
                stack.stop(name, s)
    observability()
    failed = [r for r in results if not r["ok"]]
    out = args.work / "infrastructure.json"
    out.write_text(json.dumps(results, indent=2, default=str), encoding="utf-8")
    print(f"{len(results) - len(failed)}/{len(results)} checks passed; {out}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
