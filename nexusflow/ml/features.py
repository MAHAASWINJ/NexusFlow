"""Model input definitions shared by training and serving, so both build features the same way."""

from __future__ import annotations

import numpy as np
import pandas as pd

from nexusflow.features.definitions import PROFILE_FEATURES, PURCHASE_FEATURES

PURCHASE_MODEL_COLUMNS = list(PURCHASE_FEATURES)

# Facts of the transaction itself, known when it is scored (from the payment request and its session).
FRAUD_REQUEST_NUMERIC = [
    "amount_usd",
    "event_hour",
    "failed_attempts_this_order",
    "session_views",
    "session_cart_additions",
    "session_seconds_to_payment",
]
FRAUD_REQUEST_CATEGORICAL = ["payment_method", "device_type", "country"]
FRAUD_PROFILE = list(PROFILE_FEATURES)  # from Feast customer_profile, as of the transaction time

FRAUD_DERIVED = [
    "has_history",
    "is_home_country",
    "is_usual_device",
    "is_usual_payment_method",
    "amount_to_avg_purchase",
    "amount_to_max_purchase",
]
PROFILE_NUMERIC = ["purchases_to_date", "events_to_date", "failed_payments_7d", "countries_to_date", "tenure_days"]
FRAUD_MODEL_NUMERIC = [*FRAUD_REQUEST_NUMERIC, *PROFILE_NUMERIC, *FRAUD_DERIVED]
FRAUD_MODEL_CATEGORICAL = FRAUD_REQUEST_CATEGORICAL
FRAUD_MODEL_COLUMNS = FRAUD_MODEL_NUMERIC + FRAUD_MODEL_CATEGORICAL


def purchase_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Missing features (no snapshot for the customer) become 0, matching 'no recent activity'."""
    out = df.reindex(columns=PURCHASE_MODEL_COLUMNS)
    return out.apply(pd.to_numeric, errors="coerce").fillna(0.0)


def fraud_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Request facts + customer profile -> model inputs. Used verbatim by training and the API."""
    d = df.copy()
    for col in FRAUD_PROFILE + FRAUD_REQUEST_NUMERIC + FRAUD_REQUEST_CATEGORICAL:
        if col not in d.columns:  # e.g. no Feast profile yet for a new customer
            d[col] = None
    for col in [*FRAUD_REQUEST_NUMERIC, *PROFILE_NUMERIC, "avg_purchase_usd", "max_purchase_usd"]:
        d[col] = pd.to_numeric(d[col], errors="coerce")
    has_history = d["events_to_date"].fillna(0) > 0
    d["has_history"] = has_history.astype(int)

    def same(a: str, b: str) -> pd.Series:
        return ((d[a].astype(str) == d[b].astype(str)) & d[b].notna() & has_history).astype(int)

    d["is_home_country"] = same("country", "home_country")
    d["is_usual_device"] = same("device_type", "usual_device")
    d["is_usual_payment_method"] = same("payment_method", "usual_payment_method")
    avg = d["avg_purchase_usd"].where(d["avg_purchase_usd"] > 0)
    mx = d["max_purchase_usd"].where(d["max_purchase_usd"] > 0)
    d["amount_to_avg_purchase"] = (d["amount_usd"] / avg).replace([np.inf, -np.inf], np.nan).fillna(-1.0)
    d["amount_to_max_purchase"] = (d["amount_usd"] / mx).replace([np.inf, -np.inf], np.nan).fillna(-1.0)
    out = d.reindex(columns=FRAUD_MODEL_COLUMNS)
    out[FRAUD_MODEL_NUMERIC] = out[FRAUD_MODEL_NUMERIC].fillna(0.0).astype(float)
    out[FRAUD_MODEL_CATEGORICAL] = out[FRAUD_MODEL_CATEGORICAL].fillna("unknown").astype(str)
    return out
