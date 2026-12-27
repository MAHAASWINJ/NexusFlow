"""Model registry access for serving and monitoring: champion models, thresholds and references."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from typing import Any

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient

from nexusflow.config import get_settings

CHAMPION = "champion"


@dataclass
class LoadedModel:
    name: str
    version: str
    run_id: str
    model: Any
    threshold: float
    loaded_at: float


_cache: dict[str, LoadedModel] = {}
_lock = threading.Lock()


def _client() -> MlflowClient:
    mlflow.set_tracking_uri(get_settings().mlflow_tracking_uri)
    return MlflowClient()


def champion_version(name: str):
    try:
        return _client().get_model_version_by_alias(name, CHAMPION)
    except mlflow.exceptions.MlflowException as exc:
        raise LookupError(f"no {CHAMPION} version registered for {name}") from exc


def load_champion(name: str, max_age_s: float = 60.0) -> LoadedModel:
    """Champion model, reloaded when the alias moves (checked at most once per ``max_age_s``)."""
    with _lock:
        cached = _cache.get(name)
        if cached and time.monotonic() - cached.loaded_at < max_age_s:
            return cached
        mv = champion_version(name)
        if cached and cached.version == mv.version:
            cached.loaded_at = time.monotonic()
            return cached
        run = _client().get_run(mv.run_id)
        threshold = float(run.data.tags.get("decision_threshold", 0.5))
        model = mlflow.sklearn.load_model(f"models:/{name}/{mv.version}")
        loaded = LoadedModel(name, str(mv.version), mv.run_id, model, threshold, time.monotonic())
        _cache[name] = loaded
        return loaded


def champion_reference(name: str) -> tuple[str, dict]:
    mv = champion_version(name)
    path = mlflow.artifacts.download_artifacts(run_id=mv.run_id, artifact_path="reference.json")
    with open(path, encoding="utf-8") as f:
        return str(mv.version), json.load(f)


def feature_table_sample(name: str, limit: int = 3000) -> tuple[pd.DataFrame, np.ndarray]:
    """Newest rows of the model's feature table, scored by the champion (fallback drift sample)."""
    import psycopg

    from nexusflow.ml.features import CARD_COLUMNS, card_frame, fraud_frame, purchase_frame

    if name == "edit-revert-risk":  # judged only on what it actually scored
        return pd.DataFrame(), np.array([])

    s = get_settings()
    model = load_champion(name)
    with psycopg.connect(s.warehouse_dsn) as conn:
        if name == "purchase-propensity":
            # The newest *complete* day: today's snapshot is still accumulating activity.
            df = pd.read_sql(
                "SELECT * FROM features.feat_customer_daily WHERE snapshot_date = "
                "(SELECT max(snapshot_date) FROM features.feat_customer_daily WHERE feature_ts <= now()) "
                "LIMIT %s",
                conn,
                params=(limit,),
            )
            X = purchase_frame(df)
        elif name == "card-fraud-detector":
            cols = ", ".join(CARD_COLUMNS)
            df = pd.read_sql(
                f"SELECT {cols} FROM features.feat_card_transactions ORDER BY transaction_ts DESC LIMIT %s",
                conn,
                params=(limit,),
            )
            X = card_frame(df)
        else:
            df = pd.read_sql(
                "SELECT t.*, p.home_country, p.usual_device, p.usual_payment_method, p.events_to_date, "
                "p.purchases_to_date, p.avg_purchase_usd, p.max_purchase_usd, p.failed_payments_7d, "
                "p.countries_to_date, p.tenure_days FROM features.feat_transactions t "
                "LEFT JOIN features.feat_customer_profile p ON p.customer_id = t.customer_id "
                "AND p.snapshot_date = (t.transaction_ts AT TIME ZONE 'UTC')::date - 1 "
                "ORDER BY t.transaction_ts DESC LIMIT %s",
                conn,
                params=(limit,),
            )
            X = fraud_frame(df)
    scores = model.model.predict_proba(X)[:, 1] if len(X) else np.array([])
    return X, scores


def version_details(name: str, version: str) -> dict[str, Any]:
    """One model version for comparison: its run's metrics and parameters, the training run's dataset
    version and config, and the reliability curve (older versions may predate some of these)."""
    client = _client()
    mv = client.get_model_version(name, version)
    run = client.get_run(mv.run_id)
    parent_id = run.data.tags.get("mlflow.parentRunId")
    parent = client.get_run(parent_id) if parent_id else run
    try:
        path = mlflow.artifacts.download_artifacts(run_id=mv.run_id, artifact_path="calibration.json")
        with open(path, encoding="utf-8") as f:
            curve = json.load(f)["curve"]
    except (OSError, KeyError, mlflow.exceptions.MlflowException):
        curve = None
    keep = ("dataset_sha256", "dataset_rows", "config_sha256", "seed", "train_rows", "test_rows",
            "test_starts_at", "split_date", "train_from", "test_from", "test_to")  # fmt: skip
    return {
        "version": str(mv.version),
        "created_at": mv.creation_timestamp,
        "aliases": list(mv.aliases or []),
        "model_type": run.data.params.get("model_type"),
        "threshold": float(run.data.tags.get("decision_threshold", 0.5)),
        "metrics": {k: round(v, 4) for k, v in sorted(run.data.metrics.items())},
        "training": {k: parent.data.params[k] for k in keep if k in parent.data.params},
        "promotion": json.loads(mv.tags.get("promotion", "{}")) if mv.tags else {},
        "calibration": curve,
    }


def list_models() -> list[dict]:
    client = _client()
    out = []
    for rm in client.search_registered_models():
        aliases = {a: v for a, v in (rm.aliases or {}).items()}
        versions = []
        for mv in client.search_model_versions(f"name='{rm.name}'"):
            run = client.get_run(mv.run_id)
            metrics = {
                k.removeprefix("test_"): round(v, 4) for k, v in run.data.metrics.items() if k.startswith("test_")
            }
            versions.append(
                {
                    "version": mv.version,
                    "run_id": mv.run_id,
                    "created_at": mv.creation_timestamp,
                    "aliases": [a for a, v in aliases.items() if str(v) == str(mv.version)],
                    "model_type": run.data.params.get("model_type"),
                    "metrics": metrics,
                    "threshold": float(run.data.tags.get("decision_threshold", 0.5)),
                    "promotion": json.loads(mv.tags.get("promotion", "{}")) if mv.tags else {},
                }
            )
        out.append(
            {"name": rm.name, "aliases": aliases, "versions": sorted(versions, key=lambda v: -int(v["version"]))}
        )
    return out
