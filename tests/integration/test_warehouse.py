"""Warehouse load, dbt and orchestration against the running PostgreSQL (and Prefect, where noted)."""

from __future__ import annotations

import os
import socket

import psycopg
import pytest

from nexusflow.config import get_settings
from nexusflow.quality import run as run_quality
from nexusflow.warehouse import load
from nexusflow.warehouse.dbt import run_dbt
from nexusflow.warehouse.load import run as run_load

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def conn():
    s = get_settings()
    try:
        c = psycopg.connect(s.warehouse_dsn, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    yield c
    c.close()


def test_load_is_incremental_and_idempotent(conn, monkeypatch):
    # Both runs see the same list of files, so records of a live stream arriving in between do not blur the result.
    seen: dict[str, list[str]] = {}
    committed, parquet = load.committed_files, load.lake.parquet_files
    monkeypatch.setattr(load, "committed_files", lambda p: seen.setdefault(str(p), list(committed(p))))
    monkeypatch.setattr(load.lake, "parquet_files", lambda p: seen.setdefault(str(p), list(parquet(p))))
    run_load()  # catch up with whatever the lake holds
    before = conn.execute("SELECT count(*), count(DISTINCT event_id) FROM raw.events").fetchone()
    again = run_load()
    after = conn.execute("SELECT count(*), count(DISTINCT event_id) FROM raw.events").fetchone()
    assert again.rows_inserted == 0 and again.files == 0
    assert before == after and after[0] == after[1]  # one row per event_id
    assert len(seen) == 3  # silver, bronze and quarantine were really listed through the frozen view
    if after[0] == 0:
        pytest.skip("lake is empty; nothing to reconcile")
    # Every file in the manifest was loaded exactly once.
    dup = conn.execute(
        "SELECT count(*) FROM (SELECT file_path FROM raw.load_manifest "
        "GROUP BY source, file_path HAVING count(*) > 1) d"
    ).fetchone()[0]
    assert dup == 0


def test_dbt_build_passes_on_loaded_data(conn):
    if conn.execute("SELECT count(*) FROM raw.events").fetchone()[0] == 0:
        pytest.skip("warehouse is empty")
    result = run_dbt("build")
    assert result.success, result.failures
    assert result.counts.get("pass", 0) >= 40 and result.counts.get("success", 0) >= 15
    kpis = conn.execute("SELECT count(*), sum(orders_paid) FROM marts.mart_daily_kpis").fetchone()
    assert kpis[0] >= 1 and kpis[1] > 0


def test_quality_checks_are_recorded(conn):
    results = run_quality(run_id="pytest")
    names = {r.check_name for r in results}
    assert {"warehouse_freshness_minutes", "invalid_record_rate", "required_field_nulls"} <= names
    assert all(r.status in {"pass", "warn", "fail"} for r in results)
    stored = conn.execute("SELECT count(*) FROM monitoring.dq_results WHERE run_id = 'pytest'").fetchone()[0]
    assert stored >= len(results)


def _prefect_up() -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", get_settings().prefect_port)) == 0


@pytest.mark.skipif(not _prefect_up(), reason="Prefect server not running (python -m nexusflow.stack up prefect)")
def test_tasks_retry_after_transient_failures(monkeypatch):
    from prefect.client.orchestration import get_client

    from orchestration.flows import warehouse_pipeline

    s = get_settings()
    monkeypatch.setenv("PREFECT_API_URL", f"http://127.0.0.1:{s.prefect_port}/api")
    monkeypatch.setenv("NEXUSFLOW_FAIL_ONCE", "load_warehouse,dbt_build")
    state = warehouse_pipeline(run_gold=False, fail_on_dq_error=False, return_state=True)
    assert state.is_completed(), state

    import anyio

    async def run_counts() -> dict[str, int]:
        async with get_client() as client:
            runs = await client.read_task_runs()
            mine = [r for r in runs if r.flow_run_id == state.state_details.flow_run_id]
            return {r.name.rsplit("-", 1)[0]: r.run_count for r in mine}

    counts = anyio.run(run_counts)
    assert counts["load_warehouse"] == 2 and counts["dbt_build"] == 2  # failed once, then succeeded
    assert counts["data_quality_gate"] == 1
    os.environ.pop("NEXUSFLOW_FAIL_ONCE", None)
