"""Monitoring flows: data-quality checks and drift / performance reports on a schedule."""

from __future__ import annotations

from prefect import flow, get_run_logger, task


@task(retries=2, retry_delay_seconds=20)
def quality_checks() -> list[dict]:
    from nexusflow.quality import run

    return [{"check": r.check_name, "status": r.status} for r in run(run_id="scheduled")]


@task(retries=2, retry_delay_seconds=20)
def drift_reports() -> list[dict]:
    from nexusflow.monitoring.drift import run

    reports = run()
    log = get_run_logger()
    for r in reports:
        log.info("%s %s drift: %s", r.model_name, r.kind, r.status)
    return [{"model": r.model_name, "kind": r.kind, "status": r.status, "summary": r.summary} for r in reports]


@flow(name="monitoring", log_prints=True)
def monitoring() -> dict:
    return {"data_quality": quality_checks(), "drift": drift_reports()}


@task
def bounded_logs() -> dict:
    from nexusflow.housekeeping import run

    return run()


@flow(name="housekeeping", log_prints=True)
def housekeeping() -> dict:
    """Rotate large log files and delete old ones."""
    return bounded_logs()


DEPLOYMENTS = [
    monitoring.to_deployment(name="every-30-min", cron="*/30 * * * *", tags=["monitoring"]),
    housekeeping.to_deployment(name="hourly", cron="50 * * * *", tags=["maintenance"]),
]
