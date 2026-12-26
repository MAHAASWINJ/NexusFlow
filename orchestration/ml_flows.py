"""ML flows: refresh Feast, retrain both models, register and (if they win) promote them."""

from __future__ import annotations

from prefect import flow, get_run_logger, task

from orchestration.flows import dbt_build


@task(retries=2, retry_delay_seconds=30)
def apply_and_materialize_features() -> str:
    from nexusflow.features.store import apply, materialize

    apply()
    return materialize().isoformat()


@task(retries=1, retry_delay_seconds=60, timeout_seconds=3600)
def train_purchase_model() -> dict:
    from nexusflow.ml.train_purchase import train

    promo = train()
    get_run_logger().info("purchase-propensity v%s: %s", promo.version, promo.reason)
    return promo.__dict__


@task(retries=1, retry_delay_seconds=60, timeout_seconds=3600)
def train_fraud_model() -> dict:
    from nexusflow.ml.train_fraud import train

    promo = train()
    get_run_logger().info("fraud-detector v%s: %s", promo.version, promo.reason)
    return promo.__dict__


@flow(name="ml-training", log_prints=True)
def ml_training(rebuild_features: bool = True) -> dict:
    if rebuild_features:
        dbt_build(select="features")
    materialized = apply_and_materialize_features()
    return {"materialized_to": materialized, "purchase": train_purchase_model(), "fraud": train_fraud_model()}


@flow(name="feature-materialization")
def feature_materialization() -> str:
    return apply_and_materialize_features()


DEPLOYMENTS = [
    ml_training.to_deployment(name="daily", cron="30 2 * * *", tags=["ml"]),
    feature_materialization.to_deployment(name="hourly", cron="45 * * * *", tags=["ml", "features"]),
]
