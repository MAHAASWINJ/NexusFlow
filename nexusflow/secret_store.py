"""Optional: read credentials from OpenBao (open source, the community fork of Vault) instead of .env.

    python -m nexusflow.stack fetch --secrets && python -m nexusflow.stack up secrets
    python -m nexusflow.secret_store init         # once: initialise the server, a read-only token for the services
    python -m nexusflow.secret_store import-env   # copy the credentials that .env holds
    python -m nexusflow.secret_store set NAME     # store one value, typed without echo (or piped on stdin)
    python -m nexusflow.secret_store list         # names only, never values

Then set ``SECRETS_BACKEND=openbao`` and remove the values from .env. The services read the key-value entry
``secret/nexusflow`` through ``OpenBaoSource`` when they start; if OpenBao cannot be read they stop with an error
instead of continuing with other credentials.

On one machine this keeps credentials out of .env, but whoever can read ``data/openbao`` can read them too: the
unseal key and tokens are stored there. For local use .env is enough and stays the default (docs/SECRETS.md).
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from pydantic import SecretStr
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource

ROOT = Path(__file__).resolve().parent.parent
PORT = 18200
ENTRY = "nexusflow"
POLICY = f'path "secret/data/{ENTRY}" {{ capabilities = ["read"] }}'


class SecretStoreError(RuntimeError):
    """OpenBao cannot be read; the message never contains a secret."""


def call(
    address: str, method: str, path: str, token: str | None = None, body: dict | None = None, timeout: float = 10
) -> dict[str, Any]:
    request = urllib.request.Request(
        f"{address}/v1/{path}", method=method, data=json.dumps(body).encode() if body is not None else None
    )
    if token:
        request.add_header("X-Vault-Token", token)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as r:
            raw = r.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        with exc:
            try:
                reason = "; ".join(json.loads(exc.read()).get("errors") or []) or exc.reason
            except ValueError:
                reason = exc.reason
        raise SecretStoreError(f"OpenBao answered {exc.code} for {path}: {reason}") from exc
    except OSError as exc:
        raise SecretStoreError(f"OpenBao at {address} cannot be reached: {exc}") from exc


def _data_dir(env: dict[str, str]) -> Path:
    return Path(env.get("nexusflow_data_dir") or ROOT / "data") / "openbao"


def _connection(env: dict[str, str]) -> tuple[str, str]:
    """(address, read-only token), from OPENBAO_ADDR and OPENBAO_TOKEN or the files that ``init`` wrote."""
    token = env.get("openbao_token")
    if not token:
        file = Path(env.get("openbao_token_file") or _data_dir(env) / "services.token")
        try:
            token = file.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise SecretStoreError(f"no OpenBao token: set OPENBAO_TOKEN or create {file}") from exc
    return (env.get("openbao_addr") or f"http://127.0.0.1:{PORT}").rstrip("/"), token


def read(env: dict[str, str]) -> dict[str, str]:
    address, token = _connection(env)
    return call(address, "GET", f"secret/data/{ENTRY}", token)["data"]["data"]


class OpenBaoSource(PydanticBaseSettingsSource):
    """Settings from OpenBao, stored under the names of their environment variables."""

    def __init__(self, settings_cls: type[BaseSettings], *others: PydanticBaseSettingsSource) -> None:
        super().__init__(settings_cls)
        self.env: dict[str, str] = {}
        for source in reversed(others):  # the first one wins
            values = getattr(source, "env_vars", {})
            self.env |= {k.lower(): v for k, v in values.items() if v is not None}

    def get_field_value(self, field: Any, field_name: str) -> tuple[Any, str, bool]:
        return None, field_name, False  # unused: __call__ returns all values at once

    def __call__(self) -> dict[str, Any]:
        if self.env.get("secrets_backend", "env").lower() != "openbao":
            return {}
        stored = {k.lower(): v for k, v in read(self.env).items()}
        found = {}
        for name, field in self.settings_cls.model_fields.items():
            alias = field.validation_alias if isinstance(field.validation_alias, str) else name
            if alias.lower() in stored:
                found[alias] = stored[alias.lower()]
        return found


# --------------------------------------------------------------------------- the local server (stack service "openbao")


def server_config(data: Path) -> Path:
    """Write the configuration of the local server: 127.0.0.1 only, storage and unseal key in data/openbao."""
    home = data / "openbao"
    (home / "raft").mkdir(parents=True, exist_ok=True)
    key = home / "unseal.key"
    if not key.exists():
        key.write_bytes(secrets.token_bytes(32))
        key.chmod(0o600)
    config = home / "openbao.hcl"
    config.write_text(
        f"""# Generated by nexusflow.secret_store
ui = false
api_addr = "http://127.0.0.1:{PORT}"
cluster_addr = "http://127.0.0.1:{PORT + 1}"
storage "raft" {{
  path = "{(home / "raft").as_posix()}"
  node_id = "nexusflow"
}}
listener "tcp" {{
  address = "127.0.0.1:{PORT}"
  cluster_address = "127.0.0.1:{PORT + 1}"
  tls_disable = true
}}
seal "static" {{
  current_key_id = "nexusflow-1"
  current_key = "file://{key.as_posix()}"
}}
""",
        encoding="utf-8",
    )
    return config


def _environment() -> dict[str, str]:
    from dotenv import dotenv_values

    env = {k.lower(): v for k, v in dotenv_values(ROOT / ".env").items() if v}
    return env | {k.lower(): v for k, v in os.environ.items()}


def _admin(env: dict[str, str]) -> tuple[str, str]:
    file = _data_dir(env) / "admin.token"
    if not file.exists():
        raise SecretStoreError("OpenBao is not initialised here; run: python -m nexusflow.secret_store init")
    return (env.get("openbao_addr") or f"http://127.0.0.1:{PORT}").rstrip("/"), file.read_text().strip()


def _keep(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")
    path.chmod(0o600)


def init(env: dict[str, str]) -> bool:
    """Initialise the local server and create the services' token; False if that was done before."""
    address = (env.get("openbao_addr") or f"http://127.0.0.1:{PORT}").rstrip("/")
    home = _data_dir(env)
    fresh = not _wait_for(address, "sys/init")["initialized"]  # it may still be starting
    if fresh:
        made = call(address, "PUT", "sys/init", timeout=180,  # its answer holds the only copy of the keys
                    body={"recovery_shares": 1, "recovery_threshold": 1})  # fmt: skip
        _keep(home / "admin.token", made["root_token"])
        _keep(home / "recovery.key", made["recovery_keys_base64"][0])
        _wait_for(address, "sys/health")  # until it has unsealed and elected itself leader
    address, admin = _admin(env)
    if "secret/" not in call(address, "GET", "sys/mounts", admin)["data"]:
        call(address, "POST", "sys/mounts/secret", admin, {"type": "kv", "options": {"version": "2"}})
    if not (home / "services.token").exists():
        call(address, "PUT", "sys/policies/acl/nexusflow-read", admin, {"policy": POLICY})
        call(address, "POST", "sys/mounts/auth/token/tune", admin, {"max_lease_ttl": "87600h"})
        made = call(address, "POST", "auth/token/create-orphan", admin,
                    {"policies": ["nexusflow-read"], "ttl": "87600h", "display_name": "services"})  # fmt: skip
        _keep(home / "services.token", made["auth"]["client_token"])
    return fresh


def _wait_for(address: str, path: str, seconds: float = 60) -> dict[str, Any]:
    end = time.monotonic() + seconds
    while True:
        try:
            return call(address, "GET", path)
        except SecretStoreError:
            if time.monotonic() > end:
                raise
            time.sleep(0.5)


def store(env: dict[str, str], values: dict[str, str]) -> list[str]:
    """Add or replace entries, keeping the others."""
    address, admin = _admin(env)
    try:
        current = call(address, "GET", f"secret/data/{ENTRY}", admin)["data"]["data"]
    except SecretStoreError as exc:
        if "answered 404" not in str(exc):
            raise
        current = {}
    call(address, "POST", f"secret/data/{ENTRY}", admin, {"data": {**current, **values}})
    return sorted(values)


def secret_names() -> list[str]:
    """Environment names of every credential in Settings (the fields declared as SecretStr)."""
    from nexusflow.config import Settings

    return [
        (f.validation_alias if isinstance(f.validation_alias, str) else name).upper()
        for name, f in Settings.model_fields.items()
        if f.annotation is SecretStr or SecretStr in getattr(f.annotation, "__args__", ())
    ]


def main() -> int:
    p = argparse.ArgumentParser(prog="python -m nexusflow.secret_store")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("init", "import-env", "list"):
        sub.add_parser(name)
    sub.add_parser("set").add_argument("name")
    args = p.parse_args()
    env = _environment()
    try:
        if args.cmd == "init":
            print("OpenBao initialised" if init(env) else "OpenBao was already initialised")
            print(f"tokens and keys are in {_data_dir(env)}: keep them private and back them up")
        elif args.cmd == "import-env":
            values = {n: env[n.lower()] for n in secret_names() if env.get(n.lower())}
            print("stored:", ", ".join(store(env, values)))
        elif args.cmd == "list":
            address, token = _admin(env)
            print("\n".join(sorted(call(address, "GET", f"secret/data/{ENTRY}", token)["data"]["data"])))
        elif args.name.upper() not in secret_names():
            print(f"{args.name} is not a credential NexusFlow reads: {', '.join(secret_names())}", file=sys.stderr)
            return 2
        else:
            value = getpass.getpass(f"{args.name}: ") if sys.stdin.isatty() else sys.stdin.readline().rstrip("\r\n")
            print("stored:", ", ".join(store(env, {args.name.upper(): value})))
    except SecretStoreError as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
