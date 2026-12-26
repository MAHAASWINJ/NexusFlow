"""Shared ML plumbing: MLflow setup, evaluation metrics, reference statistics and model promotion.

Registry convention: each registered model has a ``champion`` alias (served by the API) and a
``challenger`` alias (the best model of the latest training run). A challenger is promoted when it beats
the current champion on the *same* holdout set (the champion is re-scored on the new holdout), by the
model's primary metric.
"""
from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from typing import Any

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

from nexusflow.config import get_settings

log = logging.getLogger("nexusflow.ml")
CHAMPION, CHALLENGER = "champion", "challenger"
# Models are saved in skops format (no arbitrary code on load). These are scikit-learn's own tree
# classes, which skops does not trust by default; nothing else is allowed.
SKOPS_TRUSTED_TYPES = ["sklearn.tree._tree.Tree",
                       "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"]


def query_df(sql: str, params: tuple = ()) -> pd.DataFrame:
    """Run a query against the warehouse and return a DataFrame (timestamps as UTC)."""
    import psycopg
    with psycopg.connect(get_settings().warehouse_dsn) as conn:
        cur = conn.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def utc(series: pd.Series) -> pd.Series:
    """Feast returns naive UTC timestamps, PostgreSQL aware ones: normalize before joining."""
    return pd.to_datetime(series, utc=True).astype("datetime64[ns, UTC]")


def setup_mlflow(experiment: str) -> str:
    s = get_settings()
    os.environ.setdefault("MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR", "false")
    mlflow.set_tracking_uri(s.mlflow_tracking_uri)
    exp = mlflow.get_experiment_by_name(experiment)
    if exp is None:
        location = (s.mlflow_artifact_root / experiment).resolve()
        location.mkdir(parents=True, exist_ok=True)
        exp_id = mlflow.create_experiment(experiment, artifact_location=location.as_uri())
    else:
        exp_id = exp.experiment_id
    mlflow.set_experiment(experiment_id=exp_id)
    return exp_id


def classification_metrics(y: np.ndarray, score: np.ndarray, threshold: float) -> dict[str, float]:
    pred = (score >= threshold).astype(int)
    out = {
        "roc_auc": roc_auc_score(y, score) if len(set(y)) > 1 else float("nan"),
        "pr_auc": average_precision_score(y, score) if len(set(y)) > 1 else float("nan"),
        "precision": precision_score(y, pred, zero_division=0),
        "recall": recall_score(y, pred, zero_division=0),
        "f1": f1_score(y, pred, zero_division=0),
        "positive_rate": float(np.mean(y)),
        "threshold": threshold,
    }
    if np.all((score >= 0) & (score <= 1)):
        out["brier"] = brier_score_loss(y, score)
    k = max(1, len(score) // 10)  # precision among the top-scored 10 %
    out["precision_at_top10pct"] = float(np.mean(y[np.argsort(-score)[:k]]))
    return {k: float(v) for k, v in out.items()}


def best_f1_threshold(y: np.ndarray, score: np.ndarray) -> float:
    candidates = np.unique(np.quantile(score, np.linspace(0.5, 0.999, 200)))
    f1s = [f1_score(y, (score >= t).astype(int), zero_division=0) for t in candidates]
    return float(candidates[int(np.argmax(f1s))]) if len(candidates) else 0.5


def reference_stats(features: pd.DataFrame, scores: np.ndarray, bins: int = 10) -> dict[str, Any]:
    """Training distributions used by drift monitoring: quantile bin edges and proportions per feature."""
    ref: dict[str, Any] = {"features": {}, "n_rows": len(features)}
    for col in features.columns:
        s = features[col]
        if pd.api.types.is_numeric_dtype(s):
            values = s.astype(float).dropna().to_numpy()
            edges = np.unique(np.quantile(values, np.linspace(0, 1, bins + 1))) if len(values) else np.array([])
            counts = np.histogram(values, bins=edges)[0] if len(edges) > 1 else np.array([len(values)])
            ref["features"][col] = {"type": "numeric", "edges": edges.tolist(),
                                    "proportions": (counts / max(counts.sum(), 1)).tolist(),
                                    "mean": float(values.mean()) if len(values) else None,
                                    "sample": np.random.default_rng(0).choice(values, min(2000, len(values)),
                                                                              replace=False).tolist()}
        else:
            freq = s.astype(str).value_counts(normalize=True)
            ref["features"][col] = {"type": "categorical", "proportions": freq.to_dict()}
    edges = np.linspace(0, 1, bins + 1)
    ref["prediction"] = {"edges": edges.tolist(),
                         "proportions": (np.histogram(scores, bins=edges)[0] / max(len(scores), 1)).tolist(),
                         "mean": float(np.mean(scores))}
    return ref


@dataclass
class Promotion:
    model_name: str
    version: str
    promoted: bool
    reason: str
    challenger_metric: float
    champion_metric: float | None


def register_and_promote(model_name: str, run_id: str, artifact_path: str, metric: str,
                         challenger_score: float, score_champion) -> Promotion:
    """Register the run's model, alias it challenger, and promote it to champion if it wins.

    ``score_champion(model_uri) -> float`` evaluates the current champion on the new holdout set.
    """
    client = MlflowClient()
    mv = mlflow.register_model(f"runs:/{run_id}/{artifact_path}", model_name)
    client.set_registered_model_alias(model_name, CHALLENGER, mv.version)
    try:
        champ = client.get_model_version_by_alias(model_name, CHAMPION)
    except mlflow.exceptions.MlflowException:
        champ = None
    champion_score = None
    if champ is None:
        promoted, reason = True, "no champion yet"
    else:
        champion_score = float(score_champion(f"models:/{model_name}@{CHAMPION}"))
        promoted = challenger_score > champion_score
        reason = (f"{metric} {challenger_score:.4f} vs champion v{champ.version} {champion_score:.4f} "
                  f"on the same holdout")
    if promoted:
        client.set_registered_model_alias(model_name, CHAMPION, mv.version)
    client.set_model_version_tag(model_name, mv.version, "promotion", json.dumps(
        {"promoted": promoted, "reason": reason, "metric": metric}))
    log.info("%s v%s: %s (%s)", model_name, mv.version, "promoted to champion" if promoted else "kept as challenger",
             reason)
    return Promotion(model_name, mv.version, promoted, reason, challenger_score, champion_score)


def promote(model_name: str, version: str) -> None:
    """Manual promotion (used by the API/dashboard)."""
    client = MlflowClient()
    client.get_model_version(model_name, version)  # raises if it does not exist
    client.set_registered_model_alias(model_name, CHAMPION, version)
    client.set_model_version_tag(model_name, version, "promotion",
                                 json.dumps({"promoted": True, "reason": "manual promotion"}))
