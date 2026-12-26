"""Register the scheduled deployments with the Prefect server and execute their runs.

Started by `python -m nexusflow.stack up orchestration`. Schedules are deliberately modest for a
single development machine; change them here.
"""
from __future__ import annotations

from prefect import serve

from orchestration.flows import backfill, warehouse_pipeline

DEPLOYMENTS = [
    # Hourly: incremental load, quality gate, dbt build and the last two days of Gold.
    warehouse_pipeline.to_deployment(name="hourly", cron="15 * * * *", tags=["warehouse"]),
    # On demand (no schedule): backfills are started from the Prefect UI or API with a date range.
    backfill.to_deployment(name="manual", tags=["backfill"]),
]


def extra_deployments() -> list:
    """Deployments added by later phases (ML training, monitoring), imported lazily if present."""
    found = []
    for module, names in (("orchestration.ml_flows", ("DEPLOYMENTS",)), ("orchestration.monitoring_flows",
                                                                         ("DEPLOYMENTS",))):
        try:
            mod = __import__(module, fromlist=list(names))
        except ModuleNotFoundError:
            continue
        found += list(getattr(mod, "DEPLOYMENTS", []))
    return found


if __name__ == "__main__":
    serve(*DEPLOYMENTS, *extra_deployments(), limit=1)  # one flow run at a time: memory is the constraint
