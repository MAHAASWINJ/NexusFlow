"""Predictions and the model registry."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from mlflow.exceptions import MlflowException
from pydantic import BaseModel, Field

from nexusflow.api import db
from nexusflow.api.scoring import (
    CardTransactionIn,
    EditIn,
    TransactionIn,
    score_card,
    score_customer,
    score_edits,
    score_latest_snapshot,
    score_transaction,
)
from nexusflow.api.security import Principal, require
from nexusflow.config import get_settings

CUSTOMER_ID = r"^C\d{6}$"

router = APIRouter(prefix="/api/v1", tags=["ml"])


def _no_model(exc: Exception) -> HTTPException:
    if isinstance(exc, LookupError):
        return HTTPException(
            503, f"{exc}; train it first (python -m nexusflow.ml.train_edits, train_cards, train_purchase, train_fraud)"
        )
    return HTTPException(503, f"model unavailable: {type(exc).__name__}: {str(exc)[:300]}")


SCORING_ERRORS = (LookupError, OSError, MlflowException)


@router.post("/predict/fraud", dependencies=[Depends(require("predict"))])
def predict_fraud(tx: TransactionIn) -> dict[str, Any]:
    """Synthetic mode only: this model was trained on generated payments and says nothing about real ones."""
    if get_settings().data_mode != "synthetic":
        raise HTTPException(409, "this model is trained on synthetic payments; it only runs with DATA_MODE=synthetic")
    try:
        return score_transaction(tx)
    except SCORING_ERRORS as exc:
        raise _no_model(exc) from exc


@router.post("/predict/edit", dependencies=[Depends(require("predict"))])
def predict_edit(edit: EditIn) -> dict[str, Any]:
    """Probability that this Wikipedia article edit will be reverted."""
    try:
        return score_edits([edit])[0]
    except SCORING_ERRORS as exc:
        raise _no_model(exc) from exc


@router.post("/predict/card", dependencies=[Depends(require("predict"))])
def predict_card(tx: CardTransactionIn) -> dict[str, Any]:
    """Fraud probability of a transaction in the training dataset's format. Not applicable to other payments."""
    try:
        return score_card(tx)
    except SCORING_ERRORS as exc:
        raise _no_model(exc) from exc


class OutcomeIn(BaseModel):
    model: Literal["edit-revert-risk", "card-fraud-detector", "fraud-detector"]
    entity_id: str = Field(min_length=1, max_length=100, description="The scored edit, transaction or order")
    outcome: bool = Field(description="True when the edit was reverted / the transaction was fraudulent")


@router.post("/outcomes", status_code=201)
def submit_outcome(body: OutcomeIn, who: Annotated[Principal, Depends(require("operate"))]) -> dict[str, Any]:
    """What actually happened to something a model scored. Outcomes reported by the source itself are not
    overridden; a reviewer's own entry can be corrected."""
    if not db.one(
        "SELECT 1 AS x FROM monitoring.predictions WHERE model_name = %s AND entity_id = %s LIMIT 1",
        (body.model, body.entity_id),
    ):
        raise HTTPException(404, f"{body.model} has not scored {body.entity_id}")
    kind = "revert" if body.model == "edit-revert-risk" else "fraud"
    saved = db.execute(
        "INSERT INTO raw.outcomes (entity_id, label_type, outcome, source, label_ts, submitted_by) "
        "VALUES (%s, %s, %s, 'reviewer', now(), %s) ON CONFLICT (entity_id, label_type) DO UPDATE "
        "SET outcome = EXCLUDED.outcome, label_ts = now(), submitted_by = EXCLUDED.submitted_by "
        "WHERE raw.outcomes.submitted_by IS NOT NULL",
        (body.entity_id, kind, body.outcome, who.subject),
    )
    if not saved:
        raise HTTPException(409, "the source has already confirmed this outcome")
    return {"entity_id": body.entity_id, "label_type": kind, "outcome": body.outcome, "submitted_by": who.subject}


@router.get("/outcomes/summary", dependencies=[Depends(require("read"))])
def outcome_summary() -> dict[str, Any]:
    """How many live predictions have a final outcome yet, and the measured quality once enough do."""
    from nexusflow.monitoring.drift import revert_outcomes

    if not (db.table_exists("monitoring.predictions") and db.table_exists("raw.outcomes")):
        return {"live": None, "performance": None}
    with db.pool().connection() as conn:
        live = revert_outcomes(conn)
    perf = db.one(
        "SELECT model_version, summary, sample_rows, created_at FROM monitoring.drift_reports "
        "WHERE model_name = 'edit-revert-risk' AND kind = 'performance' ORDER BY id DESC LIMIT 1"
    )
    return {"live": live, "performance": perf}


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
def recent_predictions(model: str = Query("edit-revert-risk"), limit: int = Query(50, ge=1, le=500)) -> list[dict]:
    if not db.table_exists("monitoring.predictions"):
        return []
    return db.rows(
        "SELECT p.id, p.model_name, p.model_version, p.entity_id, round(p.score::numeric, 4) AS score, "
        "p.decision, round(p.latency_ms::numeric, 1) AS latency_ms, p.predicted_at, p.source, p.event_ts, "
        "p.lookup ->> 'page_id' AS page_id, coalesce(o.outcome, l.is_fraud) AS label "
        "FROM monitoring.predictions p LEFT JOIN raw.fraud_labels l "
        "ON p.model_name IN ('fraud-detector', 'card-fraud-detector') AND l.order_id = p.entity_id "
        "LEFT JOIN raw.outcomes o ON o.entity_id = p.entity_id "
        "AND o.label_type = CASE p.model_name WHEN 'edit-revert-risk' THEN 'revert' ELSE 'fraud' END "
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
