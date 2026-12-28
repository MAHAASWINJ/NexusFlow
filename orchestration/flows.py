"""Prefect flows: the scheduled batch side of the platform (Spark streaming runs continuously on its own).

    warehouse_pipeline   load lakehouse -> warehouse, data-quality gate, dbt build, batch Gold datasets
    backfill             recompute Gold and rebuild dbt models for a date range

Run once locally:  python -m orchestration.flows warehouse_pipeline
Scheduled:         python -m nexusflow.stack up orchestration   (Prefect server + orchestration.serve)

Retries: every task retries with a delay. ``NEXUSFLOW_FAIL_ONCE=<task name>[,<task name>]`` makes the
named tasks fail on their first attempt only; it exists so tests can prove retries work end to end.
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import date, timedelta

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from nexusflow.config import ROOT, get_settings


def _fail_once(name: str) -> None:
    targets = {t.strip() for t in os.environ.get("NEXUSFLOW_FAIL_ONCE", "").split(",") if t.strip()}
    if name in targets:
        ctx = get_run_context()
        if ctx.task_run.run_count <= 1:  # first attempt of this task run
            raise RuntimeError(f"injected failure in {name} (NEXUSFLOW_FAIL_ONCE)")


@task(retries=3, retry_delay_seconds=10)
def load_warehouse() -> dict:
    _fail_once("load_warehouse")
    from nexusflow.warehouse.load import run

    result = run()
    get_run_logger().info("loaded %d files, %d new rows", result.files, result.rows_inserted)
    return {"files": result.files, "rows_inserted": result.rows_inserted, "per_source": result.per_source}


@task(retries=2, retry_delay_seconds=30)
def reconcile_shopify(hours: int = 48) -> dict:
    """Webhooks can be missed; the store itself is the reference. Does nothing until a store is configured."""
    _fail_once("reconcile_shopify")
    s = get_settings()
    if not s.shopify_store_domain:
        return {"skipped": "no Shopify store configured"}
    from argparse import Namespace

    from nexusflow.connectors.shopify.__main__ import execute

    result = execute(Namespace(cmd="reconcile", hours=hours))
    get_run_logger().info("shopify reconciliation: %s", result)
    return dict(result)  # type: ignore[call-overload]


@task(retries=2, retry_delay_seconds=30)
def sync_woocommerce(days: float = 2) -> dict:
    """WooCommerce does not repeat a webhook that failed. Does nothing until a shop is configured."""
    from nexusflow.connectors import woocommerce

    if not woocommerce.configured(get_settings()):
        return {"skipped": "no WooCommerce shop configured"}
    result = woocommerce.run_sync(days)
    get_run_logger().info("woocommerce sync: %s", result)
    return dict(result)


class DataQualityError(Exception):
    """A data-quality check failed: a data problem, which retrying cannot fix."""


def _retry_unless_data_problem(task, task_run, state) -> bool:
    exc = state.result(raise_on_failure=False)
    return not isinstance(exc, DataQualityError)


@task(retries=2, retry_delay_seconds=10, retry_condition_fn=_retry_unless_data_problem)
def data_quality_gate(fail_on_error: bool = True) -> list[dict]:
    _fail_once("data_quality_gate")
    from nexusflow.quality import run

    ctx = get_run_context()
    results = run(run_id=str(ctx.task_run.flow_run_id))
    failed = [r.check_name for r in results if r.status == "fail"]
    if failed and fail_on_error:
        # Not retried (see _retry_unless_data_problem): the pipeline stops before dbt builds on bad data.
        raise DataQualityError(f"data-quality checks failed: {failed}")
    return [{"check": r.check_name, "status": r.status, "value": r.value} for r in results]


@task(retries=2, retry_delay_seconds=10)
def reconcile_lake() -> dict:
    """Every Bronze record must be in Silver or quarantine; lost ones are republished and raise an alert."""
    import psycopg
    from psycopg.types.json import Json

    from nexusflow.config import get_settings
    from nexusflow.kafka.reconcile import reconcile

    report = reconcile(repair=True).as_dict()
    if report["lost"]:
        with psycopg.connect(get_settings().warehouse_dsn) as conn:
            conn.execute(
                "INSERT INTO monitoring.alerts (source, severity, title, details) VALUES (%s, %s, %s, %s)",
                ("reconciliation", "warning", f"{report['lost']} record(s) missing from Silver were republished",
                 Json(report)),
            )  # fmt: skip
    return report


@task(retries=2, retry_delay_seconds=30)
def dbt_build(select: str | None = None, full_refresh: bool = False) -> dict:
    _fail_once("dbt_build")
    from nexusflow.warehouse.dbt import run_dbt

    args = ["build"] + (["--select", select] if select else []) + (["--full-refresh"] if full_refresh else [])
    result = run_dbt(*args)
    if not result.success:
        raise RuntimeError(f"dbt build failed: {result.failures[:5]}")
    return result.counts


@task(retries=2, retry_delay_seconds=30, timeout_seconds=1800)
def gold_batch(days: int | None = 2, on_date: date | None = None) -> str:
    _fail_once("gold_batch")
    # Spark runs in a child process so its JVM memory is released as soon as the job ends.
    cmd = [sys.executable, "-m", "streaming.jobs.gold_batch"]
    cmd += ["--date", on_date.isoformat()] if on_date else (["--days", str(days)] if days else [])
    env = {**os.environ, "SPARK_DRIVER_MEMORY": os.environ.get("GOLD_DRIVER_MEMORY", "512m"), "PYTHONPATH": str(ROOT)}
    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
    summary = [line for line in proc.stdout.splitlines() + proc.stderr.splitlines() if "nexusflow.gold_batch" in line]
    if proc.returncode != 0:
        raise RuntimeError(f"gold batch exited {proc.returncode}: {(proc.stderr or proc.stdout)[-2000:]}")
    return summary[-1] if summary else "gold batch finished"


@flow(name="warehouse-pipeline", log_prints=True)
def warehouse_pipeline(run_gold: bool = True, fail_on_dq_error: bool = True) -> dict:
    lake = reconcile_lake()  # what it republishes is loaded by the next run
    loaded = load_warehouse()
    dq = data_quality_gate(fail_on_dq_error)
    built = dbt_build()
    gold = gold_batch(days=2) if run_gold else "skipped"
    # Last, and not fatal: what it publishes is loaded by the next run, and a store outage must not stop the rest.
    shopify = reconcile_shopify(return_state=True)
    store = shopify.result(raise_on_failure=False)
    woo = sync_woocommerce(return_state=True).result(raise_on_failure=False)
    return {
        "woocommerce": woo if isinstance(woo, dict) else {"error": str(woo)},
        "shopify": store if isinstance(store, dict) else {"error": str(store)},
        "reconciliation": lake,
        "load": loaded,
        "data_quality": dq,
        "dbt": built,
        "gold": gold,
    }


@flow(name="backfill", log_prints=True)
def backfill(start: date, end: date) -> dict:
    """Recompute Gold partitions for every date in [start, end], then rebuild all dbt models."""
    if end < start:
        raise ValueError("end must not be before start")
    load_warehouse()
    done = []
    d = start
    while d <= end:
        gold_batch(days=None, on_date=d)
        done.append(d.isoformat())
        d += timedelta(days=1)
    counts = dbt_build(full_refresh=True)
    return {"gold_dates": done, "dbt": counts}


if __name__ == "__main__":
    get_settings()  # fail fast on configuration problems
    name = sys.argv[1] if len(sys.argv) > 1 else "warehouse_pipeline"
    if name == "backfill":  # python -m orchestration.flows backfill 2026-12-01 2026-12-07
        if len(sys.argv) != 4:
            sys.exit("usage: python -m orchestration.flows backfill START_DATE END_DATE (YYYY-MM-DD)")
        print(backfill(date.fromisoformat(sys.argv[2]), date.fromisoformat(sys.argv[3])))
    elif name == "warehouse_pipeline":
        print(warehouse_pipeline())
    else:
        sys.exit(f"unknown flow {name!r}; choose warehouse_pipeline or backfill")
