"""Run the CI jobs locally, the same way GitHub Actions runs them (.github/workflows/ci.yml).

    python scripts/ci.py                # lint, typecheck, unit, audit, frontend, contracts, dbt, observability
    python scripts/ci.py lint unit      # selected jobs
    python scripts/ci.py integration    # needs: python -m nexusflow.stack up core

Type checking and the dependency audit run from .venv-tools (mypy and pip-audit conflict with dbt's
pinned dependencies); create it once with:
    python -m venv .venv-tools
    .venv-tools/Scripts/pip install "mypy==1.18.*" "pip-audit==2.9.*" types-psutil types-requests
"""

from __future__ import annotations

import os
import shutil
import ssl
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WIN = os.name == "nt"
VENV = ROOT / ".venv" / ("Scripts" if WIN else "bin")
TOOLS = ROOT / ".venv-tools" / ("Scripts" if WIN else "bin")
PY = str(VENV / "python")
TOOLS_PY = str(TOOLS / "python")
IGNORED_VULNS = ["GHSA-rr9w-vmjp-9cg9"]  # pillow: no fixed release yet (see ci.yml)


def run(cmd: list[str], cwd: Path = ROOT, env: dict[str, str] | None = None) -> None:
    print(f"$ {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, cwd=cwd, env={**os.environ, "PYTHONUTF8": "1", **(env or {})}, check=True)


def windows_ca_bundle() -> str:
    """Export the Windows trusted roots so `requests` (pip-audit) works behind TLS-inspecting antivirus."""
    target = ROOT / "data" / "tmp" / "windows-ca.pem"
    target.parent.mkdir(parents=True, exist_ok=True)
    enum_certificates = getattr(ssl, "enum_certificates")  # noqa: B009 - Windows-only API; keeps mypy portable
    pem = [
        ssl.DER_cert_to_PEM_cert(cert)
        for store in ("ROOT", "CA")
        for cert, enc, _ in enum_certificates(store)
        if enc == "x509_asn"
    ]
    target.write_text("".join(pem), encoding="ascii")
    return str(target)


def lint() -> None:
    run([PY, "-m", "ruff", "format", "--check", "."])
    run([PY, "-m", "ruff", "check", "."])
    run([PY, "scripts/check_lock.py"])  # the lock must also resolve on Linux (CI, containers)


def typecheck() -> None:
    run([TOOLS_PY, "-m", "mypy"])


def unit() -> None:
    run([PY, "-m", "pytest", "tests/unit", "-q", "--cov", "--cov-report=term", "-p", "no:cacheprovider"])


def audit() -> None:
    env = {"REQUESTS_CA_BUNDLE": windows_ca_bundle()} if WIN else {}
    site = ROOT / ".venv" / ("Lib" if WIN else f"lib/python{sys.version_info.major}.{sys.version_info.minor}")
    site = site / "site-packages"
    cmd = [TOOLS_PY, "-m", "pip_audit", "--path", str(site), "--progress-spinner", "off"]
    cmd += ["--cache-dir", str(ROOT / "data" / "tmp" / "pip-audit-cache")]
    for v in IGNORED_VULNS:
        cmd += ["--ignore-vuln", v]
    run(cmd, env=env)
    npm = shutil.which("npm") or "npm"
    node_env = {"NODE_OPTIONS": "--use-system-ca"} if WIN else {}
    run([npm, "audit", "--omit=dev", "--audit-level=high"], cwd=ROOT / "frontend", env=node_env)


def frontend() -> None:
    npm = shutil.which("npm") or "npm"
    npx = shutil.which("npx") or "npx"
    env = {"NODE_OPTIONS": "--use-system-ca"} if WIN else {}
    # CI uses `npm ci`; locally `npm install` honours the same lock file without deleting node_modules,
    # which a running dev server keeps locked on Windows.
    run([npm, "install", "--no-fund", "--no-audit"], cwd=ROOT / "frontend", env=env)
    run([npx, "tsc", "-b", "--noEmit"], cwd=ROOT / "frontend", env=env)
    run([npm, "run", "build"], cwd=ROOT / "frontend", env=env)


def contracts() -> None:
    run([PY, "-m", "nexusflow.events.contracts", "check"])
    run([PY, "-m", "nexusflow.events.contracts", "compat", "--base", os.environ.get("CONTRACTS_BASE", "origin/main")])


def dbt() -> None:
    run([PY, "-m", "nexusflow.warehouse.dbt", "parse"])
    run([PY, "-m", "nexusflow.lineage", "--check"])


def observability() -> None:
    promtool = (
        ROOT / "tools" / "prometheus" / "prometheus-3.17.0.windows-amd64" / ("promtool.exe" if WIN else "promtool")
    )
    run([str(promtool), "check", "config", "infra/observability/prometheus.yml"])
    run([str(promtool), "test", "rules", "tests/observability/alerts_test.yml"])
    run([PY, "infra/observability/build_dashboard.py"])
    run(["git", "diff", "--exit-code", "infra/observability/grafana/dashboards"])


def integration() -> None:
    run([PY, "-m", "nexusflow.bootstrap"])
    run([PY, "-m", "pytest", "tests/integration", "-m", "integration", "-q", "-ra", "-p", "no:cacheprovider"])


def ui() -> None:
    """Dashboard smoke test against the running stack (API and Vite dev server); strict, since data exists locally."""
    sys.path.insert(0, str(ROOT))
    from nexusflow.api.security import issue_token

    node = shutil.which("node") or "node"
    out = ROOT / "data" / "tmp" / "ui-smoke"
    run(
        [node, "scripts/ui-smoke.mjs", "--base", os.environ.get("UI_BASE", "http://127.0.0.1:15173"), "--strict",
         "--out", str(out)],
        cwd=ROOT / "frontend",
        env={"UI_SMOKE_TOKEN": issue_token("ui-smoke", "admin", 15)},
    )  # fmt: skip


def terraform() -> None:
    tf = shutil.which("terraform") or str(ROOT / "tools" / "terraform" / ("terraform.exe" if WIN else "terraform"))
    run([tf, "-chdir=infra/aws", "fmt", "-check", "-recursive"])
    venv_py = ROOT / ".venv-checkov" / ("Scripts/python.exe" if WIN else "bin/python")  # checkov in its own venv
    run([str(venv_py), "-m", "checkov.main", "-d", "infra/aws", "--config-file", "infra/aws/.checkov.yml"])
    # terraform validate and tflint need provider plugins; on a machine whose antivirus intercepts local TLS
    # (docs/aws.md) they fail in the plugin handshake, so they are left to CI.


JOBS = {
    "lint": lint,
    "typecheck": typecheck,
    "unit": unit,
    "audit": audit,
    "frontend": frontend,
    "contracts": contracts,
    "dbt": dbt,
    "observability": observability,
    "integration": integration,
    "ui": ui,
    "terraform": terraform,
}
DEFAULT = ["lint", "typecheck", "unit", "audit", "frontend", "contracts", "dbt", "observability"]


def main() -> int:
    chosen = sys.argv[1:] or DEFAULT
    unknown = [j for j in chosen if j not in JOBS]
    if unknown:
        print(f"unknown job(s): {unknown}; choose from {list(JOBS)}")
        return 2
    results = {}
    for job in chosen:
        t0 = time.monotonic()
        try:
            JOBS[job]()
            results[job] = f"passed ({time.monotonic() - t0:.0f}s)"
        except subprocess.CalledProcessError as exc:
            results[job] = f"FAILED (exit {exc.returncode})"
    print("\n" + "\n".join(f"{job:<12} {r}" for job, r in results.items()))
    return 0 if all(r.startswith("passed") for r in results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
