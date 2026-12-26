"""Fraud detection: is a completed payment an account-takeover fraud?

Rows are labelled payments from dbt `feat_transactions` (the label arrives 30 min to 6 h later).
Request-time facts come from that table; the customer's history comes from Feast's point-in-time join
(``fraud_model_v1`` -> customer_profile as of the payment time). ``nexusflow.ml.features.fraud_frame``
derives the model inputs, and the API uses the same function, so training and serving match.

Candidates and their settings come from ``configs/ml/fraud.toml``: supervised classifiers (random forest,
gradient boosting, logistic regression) and an isolation forest (unsupervised baseline that never sees
labels and is never promoted). Each candidate's decision threshold maximizes F1 on a validation slice
carved from the training period, and the candidate is *selected* on that validation slice. Only then is it
refitted on train + validation and evaluated once on a later, untouched time window, overall and per
scenario (new customers, foreign country, unusual device, large amount, repeated failures, night).

    python -m nexusflow.ml.train_fraud [--config configs/ml/fraud.toml]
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
from sklearn.base import clone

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
from nexusflow.ml.features import FRAUD_MODEL_CATEGORICAL, FRAUD_MODEL_COLUMNS, FRAUD_MODEL_NUMERIC, fraud_frame
from nexusflow.ml.lifecycle import Promotion, register_and_promote

log = logging.getLogger("nexusflow.ml.fraud")
MODEL_NAME = "fraud-detector"
EXPERIMENT = "fraud-detection"
BASELINE = "isolation_forest"


@dataclass
class FraudData:
    X_train: pd.DataFrame
    y_train: np.ndarray
    X_val: pd.DataFrame
    y_val: np.ndarray
    X_test: pd.DataFrame
    y_test: np.ndarray
    split_ts: str
    ts: dict[str, pd.Series] | None = None  # event time per split, for the dataset fingerprint

    def fingerprint(self) -> dict[str, Any]:
        splits = {
            "train": (self.X_train, self.y_train),
            "val": (self.X_val, self.y_val),
            "test": (self.X_test, self.y_test),
        }
        ts = self.ts or {k: pd.Series(pd.NaT, index=range(len(y))) for k, (_, y) in splits.items()}
        return dataset.fingerprint({k: (X, y, ts[k]) for k, (X, y) in splits.items()})


@dataclass
class Candidate:
    name: str
    model: Any
    threshold: float
    val: dict[str, float]
    test: dict[str, float]
    test_score: np.ndarray


def load_training_data(cfg: ml_config.TrainingConfig) -> FraudData:
    split = cfg.split
    tx = query_df(
        "SELECT payment_event_id, customer_id, transaction_ts AS event_timestamp, amount_usd, event_hour, "
        "payment_method, country, device_type, failed_attempts_this_order, session_views, "
        "session_cart_additions, session_seconds_to_payment, label_is_fraud AS label "
        "FROM features.feat_transactions WHERE label_is_fraud IS NOT NULL ORDER BY transaction_ts, payment_event_id"
    )
    tx["event_timestamp"] = utc(tx["event_timestamp"])
    min_pos = int(split.get("min_positives", 20))
    if tx["label"].sum() < min_pos:
        raise ValueError(f"only {int(tx['label'].sum())} labelled frauds; need {min_pos}+ (backfill more history)")
    store = get_store()
    profile = store.get_historical_features(
        entity_df=tx[["customer_id", "event_timestamp"]].drop_duplicates(),
        features=store.get_feature_service("fraud_model_v1"),
    ).to_df()
    profile["event_timestamp"] = utc(profile["event_timestamp"])
    data = tx.merge(profile, on=["customer_id", "event_timestamp"], how="left").sort_values(
        ["event_timestamp", "payment_event_id"], kind="stable"
    )
    n = len(data)
    test_start = int(n * (1 - split.get("test_fraction", 0.25)))
    val_start = int(test_start * (1 - split.get("val_fraction", 0.2)))
    parts = data.iloc[:val_start], data.iloc[val_start:test_start], data.iloc[test_start:]
    X = [fraud_frame(p) for p in parts]
    y = [p["label"].to_numpy(int) for p in parts]
    ts = {k: p["event_timestamp"] for k, p in zip(("train", "val", "test"), parts, strict=True)}
    return FraudData(X[0], y[0], X[1], y[1], X[2], y[2], str(data.iloc[test_start]["event_timestamp"]), ts)


def evaluate_candidates(data: FraudData, cfg: ml_config.TrainingConfig) -> dict[str, Candidate]:
    """Fit every configured candidate; deterministic for a given config and dataset."""
    out = {}
    X_trval = pd.concat([data.X_train, data.X_val])
    y_trval = np.concatenate([data.y_train, data.y_val])
    for name, params in cfg.models.items():
        if name == BASELINE:  # anomaly score on numeric features, no labels
            model = build_model(name, params, cfg.seed)
            model.fit(data.X_train[FRAUD_MODEL_NUMERIC])
            val_score = -model.score_samples(data.X_val[FRAUD_MODEL_NUMERIC])
            thr = best_f1_threshold(data.y_val, val_score)
            test_score = -model.score_samples(data.X_test[FRAUD_MODEL_NUMERIC])
        else:
            model = build_model(name, params, cfg.seed, FRAUD_MODEL_CATEGORICAL)
            model.fit(data.X_train, data.y_train)
            val_score = model.predict_proba(data.X_val)[:, 1]
            thr = best_f1_threshold(data.y_val, val_score)
            # refit on train + validation with the chosen threshold, evaluate once on the test window
            model = clone(model).fit(X_trval, y_trval)
            test_score = model.predict_proba(data.X_test)[:, 1]
        out[name] = Candidate(
            name,
            model,
            thr,
            classification_metrics(data.y_val, val_score, thr),
            classification_metrics(data.y_test, test_score, thr),
            test_score,
        )
    return out


def select(candidates: dict[str, Candidate], metric: str) -> Candidate:
    """Best supervised candidate on the *validation* slice; the test window plays no part in the choice."""
    supervised = [c for c in candidates.values() if c.name != BASELINE]
    return max(supervised, key=lambda c: (np.nan_to_num(c.val[metric], nan=-1.0), c.name))


SCENARIOS = {
    "new_customer": lambda X: X["has_history"] == 0,
    "foreign_country": lambda X: (X["has_history"] == 1) & (X["is_home_country"] == 0),
    "unusual_device": lambda X: (X["has_history"] == 1) & (X["is_usual_device"] == 0),
    "large_amount": lambda X: X["amount_to_avg_purchase"] >= 3,
    "repeated_failures": lambda X: X["failed_attempts_this_order"] >= 2,
    "night": lambda X: X["event_hour"] < 6,
    "everyday": lambda X: (X["has_history"] == 1) & (X["is_home_country"] == 1) & (X["is_usual_device"] == 1),
}


def scenario_metrics(X: pd.DataFrame, y: np.ndarray, score: np.ndarray, threshold: float) -> dict[str, dict]:
    """Test-window metrics per fraud scenario, so a model that is good on average but blind to one pattern shows."""
    out = {}
    for name, rule in SCENARIOS.items():
        mask = rule(X).to_numpy()
        n = int(mask.sum())
        row: dict[str, Any] = {"rows": n, "frauds": int(y[mask].sum()) if n else 0}
        if n:
            m = classification_metrics(y[mask], score[mask], threshold)
            row.update({k: m[k] for k in ("precision", "recall", "pr_auc")})
            row["flagged_rate"] = float(np.mean(score[mask] >= threshold))
        out[name] = row
    return out


def train(data: FraudData | None = None, cfg: ml_config.TrainingConfig | None = None) -> Promotion:
    cfg = cfg or ml_config.load("fraud")
    data = data or load_training_data(cfg)
    metric = cfg.primary_metric
    fp = data.fingerprint()
    setup_mlflow(EXPERIMENT)
    with mlflow.start_run(run_name="fraud-training") as parent:
        mlflow.log_params(
            {
                "seed": cfg.seed,
                "config_sha256": cfg.sha256[:16],
                "primary_metric": metric,
                "train_rows": len(data.y_train),
                "val_rows": len(data.y_val),
                "test_rows": len(data.y_test),
                "test_starts_at": data.split_ts,
                "train_frauds": int(data.y_train.sum()),
                "test_frauds": int(data.y_test.sum()),
                "features": ",".join(FRAUD_MODEL_COLUMNS),
                "feature_service": "fraud_model_v1",
                **dataset.mlflow_params(fp),
            }
        )
        mlflow.log_dict(fp, "dataset.json")
        mlflow.log_dict(cfg.raw, "training_config.json")
        candidates = evaluate_candidates(data, cfg)
        best = select(candidates, metric)
        mlflow.set_tags({"best_model": best.name, "dataset_sha256": fp["sha256"]})
        best_run_id = ""
        for c in candidates.values():
            with mlflow.start_run(run_name=c.name, nested=True) as run:
                mlflow.log_params(
                    {"model_type": c.name, **cfg.models[c.name], "decision_threshold": round(c.threshold, 6)}
                )
                mlflow.log_metrics(
                    {**{f"val_{k}": v for k, v in c.val.items()}, **{f"test_{k}": v for k, v in c.test.items()}}
                )
                mlflow.set_tags(
                    {"model_name": MODEL_NAME, "decision_threshold": f"{c.threshold:.6f}", "selected": str(c is best)}
                )
                log.info(
                    "%-20s val %s=%.4f | test %s=%.4f precision=%.4f recall=%.4f",
                    c.name, metric, c.val[metric], metric, c.test[metric], c.test["precision"], c.test["recall"],
                )  # fmt: skip
                if c is not best:
                    continue
                best_run_id = run.info.run_id
                scen = scenario_metrics(data.X_test, data.y_test, c.test_score, c.threshold)
                mlflow.log_dict(scen, "scenarios.json")
                mlflow.log_metrics({f"scenario_{k}_recall": v["recall"] for k, v in scen.items() if "recall" in v})
                mlflow.log_dict(calibration(data.y_test, c.test_score), "calibration.json")
                train_score = c.model.predict_proba(data.X_train)[:, 1]
                mlflow.log_dict(reference_stats(data.X_train[FRAUD_MODEL_NUMERIC], train_score), "reference.json")
                model = c.model.named_steps["model"]
                if hasattr(model, "feature_importances_"):
                    names = c.model.named_steps["pre"].get_feature_names_out()
                    pairs = zip(names, model.feature_importances_.round(5).tolist(), strict=True)
                    mlflow.log_dict(dict(sorted(pairs, key=lambda kv: -kv[1])), "feature_importance.json")
                mlflow.sklearn.log_model(
                    c.model,
                    name="model",
                    signature=infer_signature(data.X_test, c.test_score),
                    input_example=data.X_test.head(3),
                    skops_trusted_types=SKOPS_TRUSTED_TYPES,
                )

        def score_champion(uri: str) -> float:
            model = mlflow.sklearn.load_model(uri)
            return classification_metrics(data.y_test, model.predict_proba(data.X_test)[:, 1], 0.5)[metric]

        promo = register_and_promote(MODEL_NAME, best_run_id, "model", metric, best.test, score_champion, cfg.promotion)
        mlflow.log_dict(promo.__dict__, "promotion.json")
        log.info("parent run %s: selected %s", parent.info.run_id, best.name)
    return promo


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", help="training config (default configs/ml/fraud.toml)")
    print(train(cfg=ml_config.load("fraud", ap.parse_args().config)))
