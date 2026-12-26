"""Purchase-propensity model: will a customer buy within the next 7 days?

Training rows come from dbt `feat_customer_daily` labels; features are fetched through Feast's
point-in-time join (``purchase_model_v1``). Logistic regression, random forest and gradient boosting are
compared on a time-based holdout (the latest snapshot days), all logged to MLflow; the best by PR-AUC is
registered as ``purchase-propensity`` and promoted if it beats the champion on the same holdout.

    python -m nexusflow.ml.train_purchase
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from nexusflow.features.store import get_store
from nexusflow.ml.common import (
    SKOPS_TRUSTED_TYPES,
    Promotion,
    best_f1_threshold,
    classification_metrics,
    query_df,
    reference_stats,
    register_and_promote,
    setup_mlflow,
    utc,
)
from nexusflow.ml.features import PURCHASE_MODEL_COLUMNS, purchase_frame

log = logging.getLogger("nexusflow.ml.purchase")
MODEL_NAME = "purchase-propensity"
EXPERIMENT = "purchase-propensity"
PRIMARY_METRIC = "pr_auc"


@dataclass
class TrainingData:
    X_train: pd.DataFrame
    y_train: np.ndarray
    X_test: pd.DataFrame
    y_test: np.ndarray
    split_date: str
    n_days: int


def load_training_data(holdout_fraction: float = 0.2, min_days: int = 5) -> TrainingData:
    entities = query_df(
        "SELECT customer_id, feature_ts AS event_timestamp, snapshot_date, label_purchase_next_7d AS label "
        "FROM features.feat_customer_daily WHERE label_purchase_next_7d IS NOT NULL"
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
    data = entities.merge(hist, on=["customer_id", "event_timestamp"], how="left")
    train, test = data[data["snapshot_date"] < split], data[data["snapshot_date"] >= split]
    return TrainingData(
        purchase_frame(train),
        train["label"].to_numpy(int),
        purchase_frame(test),
        test["label"].to_numpy(int),
        str(split),
        len(days),
    )


def candidates() -> dict[str, Pipeline]:
    return {
        "logistic_regression": Pipeline(
            [("scale", StandardScaler()), ("model", LogisticRegression(max_iter=2000, class_weight="balanced"))]
        ),
        "random_forest": Pipeline(
            [
                (
                    "model",
                    RandomForestClassifier(
                        n_estimators=200,
                        max_depth=10,
                        min_samples_leaf=5,
                        class_weight="balanced_subsample",
                        n_jobs=2,
                        random_state=42,
                    ),
                )
            ]
        ),
        "gradient_boosting": Pipeline(
            [
                (
                    "model",
                    HistGradientBoostingClassifier(
                        max_iter=300, learning_rate=0.05, max_leaf_nodes=31, class_weight="balanced", random_state=42
                    ),
                )
            ]
        ),
    }


def train(data: TrainingData | None = None) -> Promotion:
    data = data or load_training_data()
    setup_mlflow(EXPERIMENT)
    results: list[tuple[float, str, str, float]] = []  # (score, run_id, name, threshold)
    with mlflow.start_run(run_name="purchase-training") as parent:
        mlflow.log_params(
            {
                "train_rows": len(data.y_train),
                "test_rows": len(data.y_test),
                "split_date": data.split_date,
                "snapshot_days": data.n_days,
                "train_positive_rate": round(float(data.y_train.mean()), 4),
                "features": ",".join(PURCHASE_MODEL_COLUMNS),
                "feature_service": "purchase_model_v1",
            }
        )
        for name, pipe in candidates().items():
            with mlflow.start_run(run_name=name, nested=True) as run:
                pipe.fit(data.X_train, data.y_train)
                train_score = pipe.predict_proba(data.X_train)[:, 1]
                threshold = best_f1_threshold(data.y_train, train_score)  # chosen on training data only
                score = pipe.predict_proba(data.X_test)[:, 1]
                metrics = classification_metrics(data.y_test, score, threshold)
                mlflow.log_params(
                    {
                        "model_type": name,
                        **{k: v for k, v in pipe.get_params().items() if k.startswith("model__") and np.isscalar(v)},
                    }
                )
                mlflow.log_metrics({f"test_{k}": v for k, v in metrics.items()})
                mlflow.log_dict(reference_stats(data.X_train, train_score), "reference.json")
                mlflow.sklearn.log_model(
                    pipe,
                    name="model",
                    signature=infer_signature(data.X_test, score),
                    input_example=data.X_test.head(3),
                    skops_trusted_types=SKOPS_TRUSTED_TYPES,
                )
                mlflow.set_tags({"model_name": MODEL_NAME, "decision_threshold": f"{threshold:.6f}"})
                results.append((metrics[PRIMARY_METRIC], run.info.run_id, name, threshold))
                log.info(
                    "%-20s pr_auc=%.4f roc_auc=%.4f f1=%.4f", name, metrics["pr_auc"], metrics["roc_auc"], metrics["f1"]
                )
        best_score, best_run, best_name, _ = max(results)
        mlflow.set_tags({"best_model": best_name, "best_run_id": best_run})

        def score_champion(uri: str) -> float:
            model = mlflow.sklearn.load_model(uri)
            return classification_metrics(data.y_test, model.predict_proba(data.X_test)[:, 1], 0.5)[PRIMARY_METRIC]

        promo = register_and_promote(MODEL_NAME, best_run, "model", PRIMARY_METRIC, best_score, score_champion)
        mlflow.log_dict(promo.__dict__, "promotion.json")
        log.info("parent run %s: best %s (%.4f)", parent.info.run_id, best_name, best_score)
    return promo


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(train())
