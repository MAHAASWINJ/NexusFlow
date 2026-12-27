"""ML flows: refresh Feast, retrain the models, register and (if they pass every gate) promote them."""

from __future__ import annotations

from prefect import flow, get_run_logger, task

from nexusflow.config import get_settings
from orchestration.flows import dbt_build


@task(retries=2, retry_delay_seconds=30)
def apply_and_materialize_features() -> str:
    from nexusflow.features.store import apply, materialize

    apply()
    return materialize().isoformat()


@task(retries=1, retry_delay_seconds=60, timeout_seconds=3600)
def train_fraud_model() -> dict:
    from nexusflow.ml.train_fraud import train

    promo = train()
    get_run_logger().info("fraud-detector v%s: %s", promo.version, promo.reason)
    return promo.__dict__


@task(retries=1, retry_delay_seconds=60, timeout_seconds=3600)
def train_real_model(module: str) -> dict:
    """A model without enough data yet is reported, not trained on something else."""
    from importlib import import_module

    try:
        promo = import_module(f"nexusflow.ml.{module}").train()
    except ValueError as exc:
        get_run_logger().warning("%s skipped: %s", module, exc)
        return {"skipped": str(exc)}
    get_run_logger().info("%s v%s: %s", promo.model_name, promo.version, promo.reason)
    return dict(promo.__dict__)


@flow(name="ml-training", log_prints=True)
def ml_training(rebuild_features: bool = True) -> dict:
    if rebuild_features:
        dbt_build(select="features")
    materialized = apply_and_materialize_features()
    results = {m: train_real_model(m) for m in ("train_edits", "train_cards", "train_purchase")}
    if get_settings().data_mode == "synthetic":  # the generated-payments model exists only there
        results["train_fraud"] = train_fraud_model()
    return {"materialized_to": materialized, **results}


@flow(name="feature-materialization")
def feature_materialization() -> str:
    return apply_and_materialize_features()


DEPLOYMENTS = [
    ml_training.to_deployment(name="daily", cron="30 2 * * *", tags=["ml"]),
    feature_materialization.to_deployment(name="hourly", cron="45 * * * *", tags=["ml", "features"]),
]
