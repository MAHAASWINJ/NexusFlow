"""Fraud detection: is a completed payment an account-takeover fraud?

Rows are labelled payments from dbt `feat_transactions` (the label arrives 30 min to 6 h later).
Request-time facts come from that table; the customer's history comes from Feast's point-in-time join
(``fraud_model_v1`` -> customer_profile as of the payment time). ``nexusflow.ml.features.fraud_frame``
derives the model inputs, and the API uses the same function, so training and serving match.

Models: a random-forest classifier (supervised) and an isolation forest (unsupervised baseline that
never sees labels). The decision threshold maximizes F1 on a validation slice carved from the training
period, then everything is evaluated on a later, untouched time window.

    python -m nexusflow.ml.train_fraud
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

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
from nexusflow.ml.features import FRAUD_MODEL_CATEGORICAL, FRAUD_MODEL_COLUMNS, FRAUD_MODEL_NUMERIC, fraud_frame

log = logging.getLogger("nexusflow.ml.fraud")
MODEL_NAME = "fraud-detector"
EXPERIMENT = "fraud-detection"
PRIMARY_METRIC = "pr_auc"  # fraud is rare: PR-AUC, not accuracy or ROC-AUC, is the headline metric


@dataclass
class FraudData:
    X_train: pd.DataFrame
    y_train: np.ndarray
    X_val: pd.DataFrame
    y_val: np.ndarray
    X_test: pd.DataFrame
    y_test: np.ndarray
    split_ts: str


def load_training_data(test_fraction: float = 0.25, val_fraction: float = 0.2, min_frauds: int = 20) -> FraudData:
    tx = query_df(
        "SELECT payment_event_id, customer_id, transaction_ts AS event_timestamp, amount_usd, event_hour, "
        "payment_method, country, device_type, failed_attempts_this_order, session_views, "
        "session_cart_additions, session_seconds_to_payment, label_is_fraud AS label "
        "FROM features.feat_transactions WHERE label_is_fraud IS NOT NULL ORDER BY transaction_ts"
    )
    tx["event_timestamp"] = utc(tx["event_timestamp"])
    if tx["label"].sum() < min_frauds:
        raise ValueError(f"only {int(tx['label'].sum())} labelled frauds; need {min_frauds}+ (backfill more history)")
    store = get_store()
    profile = store.get_historical_features(
        entity_df=tx[["customer_id", "event_timestamp"]].drop_duplicates(),
        features=store.get_feature_service("fraud_model_v1"),
    ).to_df()
    profile["event_timestamp"] = utc(profile["event_timestamp"])
    data = tx.merge(profile, on=["customer_id", "event_timestamp"], how="left").sort_values("event_timestamp")
    n = len(data)
    test_start = int(n * (1 - test_fraction))
    val_start = int(test_start * (1 - val_fraction))
    parts = data.iloc[:val_start], data.iloc[val_start:test_start], data.iloc[test_start:]
    X = [fraud_frame(p) for p in parts]
    y = [p["label"].to_numpy(int) for p in parts]
    return FraudData(X[0], y[0], X[1], y[1], X[2], y[2], str(data.iloc[test_start]["event_timestamp"]))


def random_forest() -> Pipeline:
    pre = ColumnTransformer(
        [("cat", OneHotEncoder(handle_unknown="ignore"), FRAUD_MODEL_CATEGORICAL)], remainder="passthrough"
    )
    return Pipeline(
        [
            ("pre", pre),
            (
                "model",
                RandomForestClassifier(
                    n_estimators=300,
                    max_depth=12,
                    min_samples_leaf=3,
                    class_weight="balanced_subsample",
                    n_jobs=2,
                    random_state=42,
                ),
            ),
        ]
    )


def train(data: FraudData | None = None) -> Promotion:
    data = data or load_training_data()
    setup_mlflow(EXPERIMENT)
    with mlflow.start_run(run_name="fraud-training") as parent:
        mlflow.log_params(
            {
                "train_rows": len(data.y_train),
                "val_rows": len(data.y_val),
                "test_rows": len(data.y_test),
                "test_starts_at": data.split_ts,
                "train_frauds": int(data.y_train.sum()),
                "test_frauds": int(data.y_test.sum()),
                "features": ",".join(FRAUD_MODEL_COLUMNS),
                "feature_service": "fraud_model_v1",
            }
        )

        # Unsupervised baseline: anomaly score on numeric features, threshold tuned on validation.
        with mlflow.start_run(run_name="isolation_forest_baseline", nested=True):
            iso = IsolationForest(n_estimators=200, contamination="auto", random_state=42)
            iso.fit(data.X_train[FRAUD_MODEL_NUMERIC])
            val_score = -iso.score_samples(data.X_val[FRAUD_MODEL_NUMERIC])
            thr = best_f1_threshold(data.y_val, val_score)
            m = classification_metrics(data.y_test, -iso.score_samples(data.X_test[FRAUD_MODEL_NUMERIC]), thr)
            mlflow.log_params({"model_type": "isolation_forest", "n_estimators": 200})
            mlflow.log_metrics({f"test_{k}": v for k, v in m.items()})
            log.info(
                "isolation forest     pr_auc=%.4f precision=%.4f recall=%.4f", m["pr_auc"], m["precision"], m["recall"]
            )

        with mlflow.start_run(run_name="random_forest", nested=True) as run:
            rf = random_forest()
            rf.fit(data.X_train, data.y_train)
            thr = best_f1_threshold(data.y_val, rf.predict_proba(data.X_val)[:, 1])
            # Refit on train + validation with the chosen threshold, evaluate once on the test window.
            rf.fit(pd.concat([data.X_train, data.X_val]), np.concatenate([data.y_train, data.y_val]))
            score = rf.predict_proba(data.X_test)[:, 1]
            metrics = classification_metrics(data.y_test, score, thr)
            mlflow.log_params(
                {
                    "model_type": "random_forest",
                    "n_estimators": 300,
                    "max_depth": 12,
                    "decision_threshold": round(thr, 6),
                }
            )
            mlflow.log_metrics({f"test_{k}": v for k, v in metrics.items()})
            mlflow.log_dict(
                reference_stats(data.X_train[FRAUD_MODEL_NUMERIC], rf.predict_proba(data.X_train)[:, 1]),
                "reference.json",
            )
            importances = rf.named_steps["model"].feature_importances_
            names = rf.named_steps["pre"].get_feature_names_out()
            mlflow.log_dict(
                dict(sorted(zip(names, importances.round(5).tolist(), strict=True), key=lambda kv: -kv[1])),
                "feature_importance.json",
            )
            mlflow.sklearn.log_model(
                rf,
                name="model",
                signature=infer_signature(data.X_test, score),
                input_example=data.X_test.head(3),
                skops_trusted_types=SKOPS_TRUSTED_TYPES,
            )
            mlflow.set_tags({"model_name": MODEL_NAME, "decision_threshold": f"{thr:.6f}"})
            log.info(
                "random forest        pr_auc=%.4f precision=%.4f recall=%.4f f1=%.4f (threshold %.3f)",
                metrics["pr_auc"],
                metrics["precision"],
                metrics["recall"],
                metrics["f1"],
                thr,
            )

        def score_champion(uri: str) -> float:
            model = mlflow.sklearn.load_model(uri)
            return classification_metrics(data.y_test, model.predict_proba(data.X_test)[:, 1], 0.5)[PRIMARY_METRIC]

        promo = register_and_promote(
            MODEL_NAME, run.info.run_id, "model", PRIMARY_METRIC, metrics[PRIMARY_METRIC], score_champion
        )
        mlflow.log_dict(promo.__dict__, "promotion.json")
        log.info("parent run %s", parent.info.run_id)
    return promo


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(train())
