"""Shared feature derivation used by training and serving."""

from __future__ import annotations

import numpy as np
import pandas as pd

from nexusflow.ml.common import best_f1_threshold, classification_metrics, reference_stats
from nexusflow.ml.features import FRAUD_MODEL_COLUMNS, PURCHASE_MODEL_COLUMNS, fraud_frame, purchase_frame

TX = {
    "amount_usd": 300.0,
    "event_hour": 3,
    "failed_attempts_this_order": 2,
    "session_views": 1,
    "session_cart_additions": 1,
    "session_seconds_to_payment": 40,
    "payment_method": "card",
    "device_type": "mobile",
    "country": "FR",
}
PROFILE = {
    "events_to_date": 120,
    "purchases_to_date": 6,
    "avg_purchase_usd": 100.0,
    "max_purchase_usd": 150.0,
    "failed_payments_7d": 0,
    "countries_to_date": 1,
    "tenure_days": 20,
    "home_country": "DE",
    "usual_device": "mobile",
    "usual_payment_method": "paypal",
}


def test_fraud_frame_compares_the_transaction_with_the_profile():
    row = fraud_frame(pd.DataFrame([{**TX, **PROFILE}])).iloc[0]
    assert list(fraud_frame(pd.DataFrame([{**TX, **PROFILE}])).columns) == FRAUD_MODEL_COLUMNS
    assert row["has_history"] == 1
    assert row["is_home_country"] == 0  # FR vs DE
    assert row["is_usual_device"] == 1
    assert row["is_usual_payment_method"] == 0
    assert row["amount_to_avg_purchase"] == 3.0 and row["amount_to_max_purchase"] == 2.0


def test_fraud_frame_handles_customers_without_history():
    row = fraud_frame(pd.DataFrame([TX])).iloc[0]  # no Feast profile (new customer)
    assert row["has_history"] == 0 and row["is_home_country"] == 0
    assert row["amount_to_avg_purchase"] == -1.0
    numeric = [c for c in FRAUD_MODEL_COLUMNS if c not in ("payment_method", "device_type", "country")]
    assert not row[numeric].isna().any()


def test_purchase_frame_fills_missing_snapshots_with_zero():
    out = purchase_frame(pd.DataFrame([{"views_7d": 3}, {}]))
    assert list(out.columns) == PURCHASE_MODEL_COLUMNS
    assert out.loc[0, "views_7d"] == 3 and out.loc[1].sum() == 0


def test_metrics_and_threshold():
    y = np.array([0, 0, 0, 1, 1, 0, 1, 0, 0, 1])
    s = np.array([0.1, 0.2, 0.15, 0.9, 0.8, 0.3, 0.7, 0.05, 0.4, 0.6])
    m = classification_metrics(y, s, 0.5)
    assert m["roc_auc"] == 1.0 and m["precision"] == 1.0 and m["recall"] == 1.0
    assert 0.4 <= best_f1_threshold(y, s) <= 0.6


def test_reference_stats_shape():
    ref = reference_stats(pd.DataFrame({"a": np.arange(100.0), "c": ["x", "y"] * 50}), np.linspace(0, 1, 100))
    assert abs(sum(ref["features"]["a"]["proportions"]) - 1) < 1e-9
    assert ref["features"]["c"]["proportions"] == {"x": 0.5, "y": 0.5}
    assert len(ref["prediction"]["proportions"]) == 10
