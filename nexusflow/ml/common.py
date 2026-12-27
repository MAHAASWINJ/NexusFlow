"""Shared ML plumbing: MLflow setup, candidate models, evaluation and calibration metrics, reference statistics.

Promotion, rollback and the champion history live in ``nexusflow.ml.lifecycle``.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from typing import Any

import mlflow
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from nexusflow.config import get_settings

log = logging.getLogger("nexusflow.ml")
# Models are saved in skops format (no arbitrary code on load). These are scikit-learn's own tree
# classes, which skops does not trust by default; nothing else is allowed.
SKOPS_TRUSTED_TYPES = [
    "sklearn.tree._tree.Tree",
    "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor",
    "sklearn.calibration._CalibratedClassifier",
    "sklearn.calibration._SigmoidCalibration",
]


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
    y, score = np.asarray(y), np.asarray(score)
    pred = (score >= threshold).astype(int)
    out = {
        "roc_auc": roc_auc_score(y, score) if len(set(y)) > 1 else float("nan"),
        "pr_auc": average_precision_score(y, score) if len(set(y)) > 1 else float("nan"),
        "precision": precision_score(y, pred, zero_division=0),
        "recall": recall_score(y, pred, zero_division=0),
        "f1": f1_score(y, pred, zero_division=0),
        "false_positive_rate": float(np.mean(pred[y == 0])) if (y == 0).any() else float("nan"),
        "true_positives": int(((pred == 1) & (y == 1)).sum()),
        "false_positives": int(((pred == 1) & (y == 0)).sum()),
        "false_negatives": int(((pred == 0) & (y == 1)).sum()),
        "true_negatives": int(((pred == 0) & (y == 0)).sum()),
        "positive_rate": float(np.mean(y)),
        "threshold": threshold,
    }
    if np.all((score >= 0) & (score <= 1)):
        out["brier"] = brier_score_loss(y, score)
        out["ece"] = calibration(y, score)["ece"]
    k = max(1, len(score) // 10)  # precision among the top-scored 10 %
    out["precision_at_top10pct"] = float(np.mean(y[np.argsort(-score)[:k]]))
    return {k: float(v) for k, v in out.items()}


def calibration(y: np.ndarray, score: np.ndarray, bins: int = 10) -> dict[str, Any]:
    """Reliability curve on equal-width bins and the expected calibration error (count-weighted gap)."""
    y, score = np.asarray(y, float), np.asarray(score, float)
    idx = np.minimum((score * bins).astype(int), bins - 1)
    curve, ece = [], 0.0
    for b in range(bins):
        mask = idx == b
        n = int(mask.sum())
        if not n:
            continue
        mean_pred, frac_pos = float(score[mask].mean()), float(y[mask].mean())
        ece += n / len(y) * abs(mean_pred - frac_pos)
        curve.append(
            {"bin": f"{b / bins:.1f}-{(b + 1) / bins:.1f}", "n": n, "mean_score": mean_pred, "positive_rate": frac_pos}
        )
    return {"ece": float(ece), "bins": bins, "curve": curve}


def build_model(kind: str, params: dict[str, Any], seed: int, categorical: Sequence[str] = ()) -> Any:
    """A candidate from a training config: ``kind`` is a ``[models.<kind>]`` section name."""
    onehot = ("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), list(categorical))
    if kind == "random_forest":
        model = RandomForestClassifier(n_jobs=2, random_state=seed, **params)
        pre = ColumnTransformer([onehot], remainder="passthrough")
    elif kind == "gradient_boosting":
        model = HistGradientBoostingClassifier(random_state=seed, **params)
        pre = ColumnTransformer([onehot], remainder="passthrough")
    elif kind == "logistic_regression":
        model = LogisticRegression(random_state=seed, **params)
        pre = ColumnTransformer([onehot], remainder=StandardScaler())
    elif kind == "isolation_forest":
        return IsolationForest(random_state=seed, contamination="auto", **params)
    else:
        raise ValueError(f"unknown model kind {kind!r}")
    return Pipeline([("pre", pre), ("model", model)])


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
            ref["features"][col] = {
                "type": "numeric",
                "edges": edges.tolist(),
                "proportions": (counts / max(counts.sum(), 1)).tolist(),
                "mean": float(values.mean()) if len(values) else None,
                "sample": np.random.default_rng(0).choice(values, min(2000, len(values)), replace=False).tolist(),
            }
        else:
            freq = s.astype(str).value_counts(normalize=True)
            ref["features"][col] = {"type": "categorical", "proportions": freq.to_dict()}
    edges = np.linspace(0, 1, bins + 1)
    ref["prediction"] = {
        "edges": edges.tolist(),
        "proportions": (np.histogram(scores, bins=edges)[0] / max(len(scores), 1)).tolist(),
        "mean": float(np.mean(scores)),
    }
    return ref
