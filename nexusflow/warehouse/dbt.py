"""Run dbt in-process with credentials from the shared settings.

Usage: python -m nexusflow.warehouse.dbt build      (any dbt arguments: run, test, source freshness, ...)
"""

from __future__ import annotations

import logging
import os
import sys
from dataclasses import dataclass

from nexusflow.config import ROOT, Settings, get_settings

PROJECT_DIR = ROOT / "warehouse" / "dbt"
log = logging.getLogger("nexusflow.warehouse.dbt")


@dataclass
class DbtResult:
    success: bool
    command: str
    counts: dict[str, int]  # status -> number of nodes
    failures: list[str]


def dbt_env(s: Settings) -> dict[str, str]:
    return {
        "NEXUSFLOW_PG_HOST": s.postgres_host,
        "NEXUSFLOW_PG_PORT": str(s.postgres_port),
        "NEXUSFLOW_PG_USER": s.postgres_user,
        "NEXUSFLOW_PG_PASSWORD": s.postgres_password.get_secret_value(),
        "NEXUSFLOW_PG_DB": s.postgres_db,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }


def run_dbt(*args: str, settings: Settings | None = None) -> DbtResult:
    from dbt.cli.main import dbtRunner

    os.environ.update(dbt_env(settings or get_settings()))
    cli = [*args, "--project-dir", str(PROJECT_DIR), "--profiles-dir", str(PROJECT_DIR)]
    res = dbtRunner().invoke(cli)
    counts: dict[str, int] = {}
    failures: list[str] = []
    for r in getattr(res.result, "results", None) or []:
        status = str(getattr(r, "status", "unknown"))
        counts[status] = counts.get(status, 0) + 1
        if status in {"error", "fail", "runtime error"}:
            failures.append(f"{r.node.unique_id}: {r.message}")
    result = DbtResult(bool(res.success), " ".join(args), counts, failures)
    if res.exception is not None:
        result.failures.append(repr(res.exception))
    log.info("dbt %s: success=%s %s", result.command, result.success, counts)
    return result


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    result = run_dbt(*(sys.argv[1:] or ["build"]))
    for f in result.failures:
        print("FAILED:", f)
    return 0 if result.success else 1


if __name__ == "__main__":
    raise SystemExit(main())
