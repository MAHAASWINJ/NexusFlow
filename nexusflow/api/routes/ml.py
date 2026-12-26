"""Predictions and the model registry."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from mlflow.exceptions import MlflowException
from pydantic import BaseModel, Field

from nexusflow.api import db
from nexusflow.api.scoring import TransactionIn, score_customer, score_latest_snapshot, score_transaction
from nexusflow.api.security import require

CUSTOMER_ID = r"^C\d{6}$"

router = APIRouter(prefix="/api/v1", tags=["ml"])


def _no_model(exc: Exception) -> HTTPException:
    if isinstance(exc, LookupError):
        return HTTPException(
            503, f"{exc}; train the models first (python -m nexusflow.ml.train_purchase / train_fraud)"
        )
    return HTTPException(503, f"model unavailable: {type(exc).__name__}: {str(exc)[:300]}")


SCORING_ERRORS = (LookupError, OSError, MlflowException)


@router.post("/predict/fraud", dependencies=[Depends(require("predict"))])
def predict_fraud(tx: TransactionIn) -> dict[str, Any]:
    try:
        return score_transaction(tx)
    except SCORING_ERRORS as exc:
        raise _no_model(exc) from exc


@router.get("/predict/purchase/{customer_id}", dependencies=[Depends(require("predict"))])
def predict_purchase(customer_id: str = Path(pattern=CUSTOMER_ID)) -> dict[str, Any]:
    try:
        return score_customer(customer_id)
    except SCORING_ERRORS as exc:
        raise _no_model(exc) from exc


@router.get("/predict/purchase", dependencies=[Depends(require("predict"))])
def top_purchase_propensity(limit: int = Query(50, ge=1, le=500)) -> list[dict[str, Any]]:
    try:
        return score_latest_snapshot(limit)
    except SCORING_ERRORS as exc:
        raise _no_model(exc) from exc


@router.get("/predictions/recent", dependencies=[Depends(require("read"))])
def recent_predictions(model: str = Query("fraud-detector"), limit: int = Query(50, ge=1, le=500)) -> list[dict]:
    if not db.table_exists("monitoring.predictions"):
        return []
    return db.rows(
        "SELECT p.id, p.model_name, p.model_version, p.entity_id, round(p.score::numeric, 4) AS score, "
        "p.decision, round(p.latency_ms::numeric, 1) AS latency_ms, p.predicted_at, l.is_fraud AS label "
        "FROM monitoring.predictions p LEFT JOIN raw.fraud_labels l "
        "ON p.model_name = 'fraud-detector' AND l.order_id = p.entity_id "
        "WHERE p.model_name = %s ORDER BY p.predicted_at DESC LIMIT %s",
        (model, limit),
    )


@router.get("/predictions/stats", dependencies=[Depends(require("read"))])
def prediction_stats(hours: int = Query(24, ge=1, le=720)) -> list[dict]:
    if not db.table_exists("monitoring.predictions"):
        return []
    return db.rows(
        "SELECT model_name, model_version, count(*) AS predictions, "
        "round(avg(score)::numeric, 4) AS mean_score, "
        "count(*) FILTER (WHERE decision) AS positive_decisions, "
        "round(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1) AS p50_latency_ms, "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1) AS p95_latency_ms "
        "FROM monitoring.predictions WHERE predicted_at > now() - make_interval(hours => %s) "
        "GROUP BY model_name, model_version ORDER BY model_name",
        (hours,),
    )


@router.get("/models", dependencies=[Depends(require("read"))])
def models() -> list[dict[str, Any]]:
    from nexusflow.monitoring.registry import list_models

    return list_models()


class PromoteIn(BaseModel):
    version: str = Field(pattern=r"^\d{1,6}$")


class RollbackIn(BaseModel):
    version: str | None = Field(default=None, pattern=r"^\d{1,6}$")


def _registry_alert(title: str) -> None:
    db.execute(
        "INSERT INTO monitoring.alerts (source, severity, title, details) VALUES ('registry', 'info', %s, '{}'::jsonb)",
        (title,),
    )


@router.get("/models/{name}/compare", dependencies=[Depends(require("read"))])
def compare(
    name: str, a: str = Query(..., pattern=r"^\d{1,6}$"), b: str = Query(..., pattern=r"^\d{1,6}$")
) -> dict[str, Any]:
    """Two registered versions side by side: metrics, settings, dataset version and reliability curve."""
    from nexusflow.monitoring.registry import version_details

    try:
        return {"model": name, "versions": [version_details(name, v) for v in (a, b)]}
    except MlflowException as exc:
        raise HTTPException(404, f"{name} v{a} or v{b} not found") from exc


@router.get("/models/{name}/history", dependencies=[Depends(require("read"))])
def champion_history(name: str) -> dict[str, Any]:
    from nexusflow.ml.lifecycle import champion, history

    try:
        return {"model": name, "champion": champion(name), "history": history(name)}
    except MlflowException as exc:
        raise HTTPException(404, f"model {name} not found") from exc


@router.post("/models/{name}/promote", dependencies=[Depends(require("admin"))])
def promote(name: str, body: PromoteIn) -> dict[str, Any]:
    from nexusflow.ml.lifecycle import promote as do_promote

    try:
        do_promote(name, body.version)
    except MlflowException as exc:
        raise HTTPException(404, f"{name} v{body.version} not found") from exc
    _registry_alert(f"{name} v{body.version} promoted to champion")
    return {"model": name, "champion": body.version}


@router.post("/models/{name}/rollback", dependencies=[Depends(require("admin"))])
def rollback(name: str, body: RollbackIn | None = None) -> dict[str, Any]:
    """Champion back to ``version``, or to the previous champion in the history."""
    from nexusflow.ml.lifecycle import rollback as do_rollback

    try:
        version = do_rollback(name, body.version if body else None)
    except MlflowException as exc:
        raise HTTPException(404, f"{name} or the requested version not found") from exc
    except (LookupError, ValueError) as exc:
        raise HTTPException(409, str(exc)) from exc
    _registry_alert(f"{name} rolled back to v{version}")
    return {"model": name, "champion": version}
