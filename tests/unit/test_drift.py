"""Drift statistics: stable data stays quiet, an injected shift raises an alert."""

from __future__ import annotations

import numpy as np
import pandas as pd

from nexusflow.config import Settings
from nexusflow.ml.common import reference_stats
from nexusflow.monitoring.drift import data_drift, prediction_drift, psi_categorical, psi_numeric

SETTINGS = Settings(postgres_password="x", jwt_secret="test-secret")  # type: ignore[arg-type]
rng = np.random.default_rng(7)


def training_frame(n: int = 5000) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "amount_usd": rng.lognormal(4.5, 0.6, n),
            "views_7d": rng.poisson(8, n).astype(float),
            "country": rng.choice(["US", "DE", "IN"], n, p=[0.5, 0.3, 0.2]),
        }
    )


def test_psi_is_near_zero_for_the_same_distribution():
    ref = reference_stats(training_frame(), rng.uniform(0, 1, 5000))
    current = training_frame(3000)
    report = {f.feature: f for f in data_drift(ref, current, SETTINGS)}
    assert all(f.status == "ok" for f in report.values()), report
    assert report["amount_usd"].psi < 0.05


def test_injected_shift_raises_an_alert():
    ref = reference_stats(training_frame(), rng.uniform(0, 1, 5000))
    shifted = training_frame(3000)
    shifted["amount_usd"] *= 3  # e.g. a currency bug multiplying amounts
    shifted["country"] = rng.choice(["US", "DE", "IN"], 3000, p=[0.1, 0.1, 0.8])
    report = {f.feature: f for f in data_drift(ref, shifted, SETTINGS)}
    assert report["amount_usd"].status == "alert" and report["amount_usd"].ks_pvalue < 1e-6
    assert report["country"].status == "alert"
    assert report["views_7d"].status == "ok"  # untouched feature stays quiet


def test_prediction_drift():
    ref = reference_stats(training_frame(), rng.beta(2, 8, 5000))
    assert prediction_drift(ref, rng.beta(2, 8, 2000), SETTINGS)[1] == "ok"
    assert prediction_drift(ref, rng.beta(8, 2, 2000), SETTINGS)[1] == "alert"


def test_psi_edge_cases():
    assert psi_numeric([0.0], [1.0], np.array([1.0])) == 0.0
    assert psi_numeric([0, 1, 2], [0.5, 0.5], np.array([])) == 0.0
    assert psi_categorical({"a": 1.0}, pd.Series(["a"] * 10)) < 1e-9
    assert psi_categorical({"a": 1.0}, pd.Series(["b"] * 10)) > 1  # an unseen category is a large shift
