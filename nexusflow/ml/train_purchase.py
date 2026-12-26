"""Purchase-propensity model: will a customer buy within the next 7 days?

Training rows come from dbt `feat_customer_daily` labels; features are fetched through Feast's
point-in-time join (``purchase_model_v1``). The candidates in ``configs/ml/purchase.toml`` (logistic
regression, random forest, gradient boosting) are compared on a time-based holdout (the latest snapshot
days), all logged to MLflow with the dataset fingerprint and calibration; the best by the primary metric is
registered as ``purchase-propensity`` and promoted if it passes the config's promotion gates.

    python -m nexusflow.ml.train_purchase [--config configs/ml/purchase.toml]
"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass
from typing import Any

import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature

from nexusflow.features.store import get_store
from nexusflow.ml import config as ml_config
from nexusflow.ml import dataset
from nexusflow.ml.common import (
    SKOPS_TRUSTED_TYPES,
    best_f1_threshold,
    build_model,
    calibration,
    classification_metrics,
    query_df,
    reference_stats,
    setup_mlflow,
    utc,
)
from nexusflow.ml.features import PURCHASE_MODEL_COLUMNS, purchase_frame
from nexusflow.ml.lifecycle import Promotion, register_and_promote

log = logging.getLogger("nexusflow.ml.purchase")
MODEL_NAME = "purchase-propensity"
EXPERIMENT = "purchase-propensity"


@dataclass
class TrainingData:
    X_train: pd.DataFrame
    y_train: np.ndarray
    X_test: pd.DataFrame
    y_test: np.ndarray
    split_date: str
    n_days: int
    ts_train: pd.Series | None = None
    ts_test: pd.Series | None = None

    def fingerprint(self) -> dict[str, Any]:
        def ts(s: pd.Series | None, n: int) -> pd.Series:
            return s if s is not None else pd.Series(pd.NaT, index=range(n))

        return dataset.fingerprint(
            {
                "train": (self.X_train, self.y_train, ts(self.ts_train, len(self.y_train))),
                "test": (self.X_test, self.y_test, ts(self.ts_test, len(self.y_test))),
            }
        )


def load_training_data(cfg: ml_config.TrainingConfig) -> TrainingData:
    holdout_fraction = cfg.split.get("holdout_fraction", 0.2)
    min_days = int(cfg.split.get("min_days", 5))
    entities = query_df(
        "SELECT customer_id, feature_ts AS event_timestamp, snapshot_date, label_purchase_next_7d AS label "
        "FROM features.feat_customer_daily WHERE label_purchase_next_7d IS NOT NULL "
        "ORDER BY snapshot_date, customer_id"
    )
    entities["event_timestamp"] = utc(entities["event_timestamp"])
    days = sorted(entities["snapshot_date"].unique())
    if len(days) < min_days:
        raise ValueError(
            f"need at least {min_days} labelled snapshot days, have {len(days)}; "
            "backfill more history (python -m nexusflow.events.publish --mode backfill)"
        )
    split = days[int(len(days) * (1 - holdout_fraction))]
    store = get_store()
    hist = store.get_historical_features(
        entity_df=entities[["customer_id", "event_timestamp"]], features=store.get_feature_service("purchase_model_v1")
    ).to_df()
    hist["event_timestamp"] = utc(hist["event_timestamp"])
    data = entities.merge(hist, on=["customer_id", "event_timestamp"], how="left").sort_values(
        ["snapshot_date", "customer_id"], kind="stable"
    )
    train, test = data[data["snapshot_date"] < split], data[data["snapshot_date"] >= split]
    return TrainingData(
        purchase_frame(train),
        train["label"].to_numpy(int),
        purchase_frame(test),
        test["label"].to_numpy(int),
        str(split),
        len(days),
        train["event_timestamp"],
        test["event_timestamp"],
    )


@dataclass
class Candidate:
    name: str
    model: Any
    threshold: float
    test: dict[str, float]
    train_score: np.ndarray
    test_score: np.ndarray


def evaluate_candidates(data: TrainingData, cfg: ml_config.TrainingConfig) -> dict[str, Candidate]:
    """Fit every configured candidate; deterministic for a given config and dataset."""
    out = {}
    for name, params in cfg.models.items():
        model = build_model(name, params, cfg.seed)
        model.fit(data.X_train, data.y_train)
        train_score = model.predict_proba(data.X_train)[:, 1]
        threshold = best_f1_threshold(data.y_train, train_score)  # chosen on training data only
        score = model.predict_proba(data.X_test)[:, 1]
        out[name] = Candidate(
            name, model, threshold, classification_metrics(data.y_test, score, threshold), train_score, score
        )
    return out


def train(data: TrainingData | None = None, cfg: ml_config.TrainingConfig | None = None) -> Promotion:
    cfg = cfg or ml_config.load("purchase")
    data = data or load_training_data(cfg)
    metric = cfg.primary_metric
    fp = data.fingerprint()
    setup_mlflow(EXPERIMENT)
    with mlflow.start_run(run_name="purchase-training") as parent:
        mlflow.log_params(
            {
                "seed": cfg.seed,
                "config_sha256": cfg.sha256[:16],
                "primary_metric": metric,
                "train_rows": len(data.y_train),
                "test_rows": len(data.y_test),
                "split_date": data.split_date,
                "snapshot_days": data.n_days,
                "train_positive_rate": round(float(data.y_train.mean()), 4),
                "features": ",".join(PURCHASE_MODEL_COLUMNS),
                "feature_service": "purchase_model_v1",
                **dataset.mlflow_params(fp),
            }
        )
        mlflow.log_dict(fp, "dataset.json")
        mlflow.log_dict(cfg.raw, "training_config.json")
        candidates = evaluate_candidates(data, cfg)
        best = max(candidates.values(), key=lambda c: (np.nan_to_num(c.test[metric], nan=-1.0), c.name))
        best_run_id = ""
        for c in candidates.values():
            with mlflow.start_run(run_name=c.name, nested=True) as run:
                mlflow.log_params({"model_type": c.name, **cfg.models[c.name]})
                mlflow.log_metrics({f"test_{k}": v for k, v in c.test.items()})
                mlflow.log_dict(calibration(data.y_test, c.test_score), "calibration.json")
                mlflow.log_dict(reference_stats(data.X_train, c.train_score), "reference.json")
                mlflow.sklearn.log_model(
                    c.model,
                    name="model",
                    signature=infer_signature(data.X_test, c.test_score),
                    input_example=data.X_test.head(3),
                    skops_trusted_types=SKOPS_TRUSTED_TYPES,
                )
                mlflow.set_tags(
                    {"model_name": MODEL_NAME, "decision_threshold": f"{c.threshold:.6f}", "selected": str(c is best)}
                )
                if c is best:
                    best_run_id = run.info.run_id
                log.info(
                    "%-20s pr_auc=%.4f roc_auc=%.4f f1=%.4f brier=%.4f ece=%.4f",
                    c.name, c.test["pr_auc"], c.test["roc_auc"], c.test["f1"], c.test["brier"], c.test["ece"],
                )  # fmt: skip
        mlflow.set_tags({"best_model": best.name, "best_run_id": best_run_id, "dataset_sha256": fp["sha256"]})

        def score_champion(uri: str) -> float:
            model = mlflow.sklearn.load_model(uri)
            return classification_metrics(data.y_test, model.predict_proba(data.X_test)[:, 1], 0.5)[metric]

        promo = register_and_promote(MODEL_NAME, best_run_id, "model", metric, best.test, score_champion, cfg.promotion)
        mlflow.log_dict(promo.__dict__, "promotion.json")
        log.info("parent run %s: best %s (%.4f)", parent.info.run_id, best.name, best.test[metric])
    return promo


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", help="training config (default configs/ml/purchase.toml)")
    print(train(cfg=ml_config.load("purchase", ap.parse_args().config)))
