"""MLOps: training configs, dataset versions, calibration, promotion gates, reproducibility and rollback."""

from __future__ import annotations

import dataclasses
from itertools import pairwise
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from nexusflow.ml import config as ml_config
from nexusflow.ml import dataset, lifecycle
from nexusflow.ml.common import calibration
from nexusflow.ml.config import PromotionPolicy
from nexusflow.ml.features import fraud_frame, purchase_frame


def synthetic_payments(n: int, seed: int) -> tuple[pd.DataFrame, np.ndarray]:
    """Raw payment rows (request facts + profile) where fraud means a foreign, unusual-device, large payment."""
    rng = np.random.default_rng(seed)
    home = rng.choice(["US", "DE", "IN"], n)
    foreign = rng.random(n) < 0.15
    raw = pd.DataFrame(
        {
            "amount_usd": rng.gamma(2, 40, n),
            "event_hour": rng.integers(0, 24, n),
            "failed_attempts_this_order": rng.poisson(0.2, n),
            "session_views": rng.poisson(5, n),
            "session_cart_additions": rng.poisson(1, n),
            "session_seconds_to_payment": rng.gamma(2, 60, n),
            "payment_method": rng.choice(["card", "paypal"], n),
            "device_type": rng.choice(["mobile", "desktop"], n),
            "country": np.where(foreign, "BR", home),
            "home_country": home,
            "usual_device": rng.choice(["mobile", "desktop"], n),
            "usual_payment_method": "card",
            "purchases_to_date": rng.integers(0, 30, n),
            "events_to_date": rng.integers(1, 300, n),
            "failed_payments_7d": rng.poisson(0.3, n),
            "countries_to_date": rng.integers(1, 3, n),
            "tenure_days": rng.integers(1, 400, n),
            "avg_purchase_usd": rng.gamma(2, 40, n),
            "max_purchase_usd": rng.gamma(4, 50, n),
        }
    )
    logit = (
        -4 + 2.5 * foreign + 1.2 * (raw["device_type"] != raw["usual_device"]) + 0.8 * raw["failed_attempts_this_order"]
    )
    y = (rng.random(n) < 1 / (1 + np.exp(-logit.to_numpy()))).astype(int)
    return raw, y


def fraud_data(seed: int = 7):
    from nexusflow.ml.train_fraud import FraudData

    raw, y = synthetic_payments(1500, seed)
    X = fraud_frame(raw)
    a, b = 800, 1100
    ts = pd.Series(pd.date_range("2026-01-01", periods=len(y), freq="min", tz="UTC"))
    return FraudData(
        X.iloc[:a],
        y[:a],
        X.iloc[a:b],
        y[a:b],
        X.iloc[b:],
        y[b:],
        "2026-01-01",
        {"train": ts[:a], "val": ts[a:b], "test": ts[b:]},
    )


def small(cfg: ml_config.TrainingConfig) -> ml_config.TrainingConfig:
    """The shipped config with smaller forests, so the test runs in seconds."""
    models = {k: dict(v) for k, v in cfg.models.items()}
    for v in models.values():
        if "n_estimators" in v:
            v["n_estimators"] = 40
        if "max_iter" in v and "learning_rate" in v:
            v["max_iter"] = 60
    return dataclasses.replace(cfg, models=models)


# --- configs ---------------------------------------------------------------------------------------


def test_shipped_configs_load_with_a_content_hash():
    for name in ("fraud", "purchase", "edits", "cards"):
        cfg = ml_config.load(name)
        assert len(cfg.sha256) == 64 and cfg.seed == 42 and cfg.primary_metric == "pr_auc"
        assert cfg.models and (cfg.promotion.min_primary_metric > 0 or cfg.promotion.min_lift > 1)
    assert "isolation_forest" in ml_config.load("fraud").models


def test_config_rejects_unknown_keys_and_metrics():
    with pytest.raises(ValueError, match="unknown keys"):
        ml_config.parse("x", "seed = 1\ntypo = 2\n[models.random_forest]\n")
    with pytest.raises(ValueError, match="primary_metric"):
        ml_config.parse("x", 'primary_metric = "accuracy"\n[models.random_forest]\n')
    with pytest.raises(TypeError):
        ml_config.parse("x", "[promotion]\nmin_auc = 1\n[models.random_forest]\n")


# --- dataset versioning ------------------------------------------------------------------------------


def test_dataset_fingerprint_is_stable_and_sensitive_to_any_change():
    d = fraud_data()
    fp = d.fingerprint()
    assert fp == fraud_data().fingerprint()
    assert fp["rows"] == 1500 and fp["splits"]["val"]["rows"] == 300
    assert fp["splits"]["train"]["from"].startswith("2026-01-01T00:00")
    changed = fraud_data()
    changed.X_test.iloc[0, 0] += 0.01
    fp2 = changed.fingerprint()
    assert fp2["sha256"] != fp["sha256"]
    assert fp2["splits"]["train"]["sha256"] == fp["splits"]["train"]["sha256"]
    relabelled = fraud_data()
    relabelled.y_train[0] = 1 - relabelled.y_train[0]
    assert relabelled.fingerprint()["sha256"] != fp["sha256"]
    assert dataset.mlflow_params(fp)["dataset_sha256"] == fp["sha256"][:16]


# --- calibration ---------------------------------------------------------------------------------------


def test_calibration_error_is_low_for_calibrated_and_high_for_overconfident_scores():
    rng = np.random.default_rng(0)
    p = rng.random(20000)
    y = (rng.random(20000) < p).astype(int)
    good = calibration(y, p)
    assert good["ece"] < 0.02 and len(good["curve"]) == 10
    bad = calibration(y, np.clip(p * 2, 0, 1))  # scores double the true probability
    assert bad["ece"] > 0.15
    assert sum(b["n"] for b in good["curve"]) == 20000


# --- promotion gates -----------------------------------------------------------------------------------


POLICY = PromotionPolicy(min_primary_metric=0.5, min_improvement=0.01, max_brier=0.1, max_ece=0.05)


def test_promotion_gates():
    ok = {"pr_auc": 0.8, "brier": 0.05, "ece": 0.02}
    assert lifecycle.decide(POLICY, "pr_auc", ok, None) == (True, [])
    assert lifecycle.decide(POLICY, "pr_auc", ok, 0.78)[0]
    promoted, failed = lifecycle.decide(POLICY, "pr_auc", ok, 0.795)  # better, but not by the margin
    assert not promoted and "does not beat champion" in failed[0]
    _, failed = lifecycle.decide(POLICY, "pr_auc", {"pr_auc": 0.4, "brier": 0.2, "ece": 0.1}, None)
    assert len(failed) == 3
    assert not lifecycle.decide(POLICY, "pr_auc", {"pr_auc": float("nan")}, None)[0]


# --- reproducibility -------------------------------------------------------------------------------------


def test_fraud_training_is_reproducible_and_selects_on_validation():
    from nexusflow.ml.train_fraud import evaluate_candidates, scenario_metrics, select

    cfg = small(ml_config.load("fraud"))
    first, second = evaluate_candidates(fraud_data(), cfg), evaluate_candidates(fraud_data(), cfg)
    assert set(first) == {"random_forest", "gradient_boosting", "logistic_regression", "isolation_forest"}
    for name in first:
        assert first[name].test == pytest.approx(second[name].test, rel=1e-12, abs=1e-15), name
        # forests average trees across 2 threads: identical up to float summation order (~1e-16)
        np.testing.assert_allclose(first[name].test_score, second[name].test_score, rtol=0, atol=1e-12)
    best = select(first, "pr_auc")
    assert best.name != "isolation_forest"
    assert best.val["pr_auc"] == max(c.val["pr_auc"] for c in first.values() if c.name != "isolation_forest")
    assert best.test["pr_auc"] > 2 * best.test["positive_rate"]  # the synthetic signal is learnt
    d = fraud_data()
    scen = scenario_metrics(d.X_test, d.y_test, best.test_score, best.threshold)
    assert scen["foreign_country"]["rows"] > 0 and scen["foreign_country"]["frauds"] > 0


def real_splits(n: int = 1800, seed: int = 3):
    from nexusflow.ml.experiment import Part, Splits
    from nexusflow.ml.features import PURCHASE_MODEL_COLUMNS

    rng = np.random.default_rng(seed)
    X = purchase_frame(pd.DataFrame(rng.poisson(3, (n, len(PURCHASE_MODEL_COLUMNS))), columns=PURCHASE_MODEL_COLUMNS))
    y = (X.iloc[:, 0] + rng.normal(0, 1, n) > 5).to_numpy(int)
    ts = pd.Series(pd.date_range("2026-01-01", periods=n, freq="min", tz="UTC"))
    cut = [0, n // 2, 3 * n // 4, n]
    return Splits(*(Part(X[a:b], y[a:b], ts[a:b]) for a, b in pairwise(cut)))


def test_experiment_is_reproducible_and_reports_the_full_evaluation():
    from nexusflow.ml import experiment

    data, cfg = real_splits(), small(ml_config.load("purchase"))
    data.check()
    a, b = experiment.fit_candidates(data, cfg), experiment.fit_candidates(data, cfg)
    for x, y in zip(a, b, strict=True):
        assert (x.name, x.calibration) == (y.name, y.calibration)
        assert x.val == pytest.approx(y.val, rel=1e-9, abs=1e-12)
    best = experiment.select(a, "pr_auc")
    out = experiment.test_metrics(data, best.model, best.threshold, {"noise": lambda X: X.iloc[:, 5].to_numpy(float)})
    m = out["metrics"]
    confusion = [m[k] for k in ("true_positives", "false_positives", "false_negatives", "true_negatives")]
    assert sum(confusion) == len(data.test.y)
    assert m["false_positive_rate"] == pytest.approx(confusion[1] / (confusion[1] + confusion[3]))
    assert m["pr_auc_ci_low"] <= m["pr_auc"] <= m["pr_auc_ci_high"]
    assert m["pr_auc"] > m["best_baseline_pr_auc"] and out["baselines"]["no_skill"] == data.test.y.mean()


def test_experiment_refuses_overlapping_or_unlabelled_parts():
    data = real_splits()
    with pytest.raises(ValueError, match="overlap"):
        dataclasses.replace(data, val=data.train).check()
    with pytest.raises(ValueError, match="not enough"):
        dataclasses.replace(data, test=dataclasses.replace(data.test, y=np.zeros_like(data.test.y))).check()


def test_weekly_split_never_shares_a_label_window():
    from datetime import date, timedelta

    from nexusflow.ml.train_purchase import split_weeks

    days = [date(2026, 1, 5) + timedelta(weeks=i) for i in range(30)]
    train, val, test = split_weeks(days, 4, 4, 7)
    for earlier, later in ((train, val), (val, test)):
        assert max(earlier) + timedelta(days=7) < min(later)
    with pytest.raises(ValueError, match="too few"):
        split_weeks(days[:8], 4, 4, 7)


def test_synthetic_quickstart_publishes_enough_history_to_train(monkeypatch):
    import importlib.util
    from datetime import date, timedelta

    from nexusflow.config import ROOT
    from nexusflow.ml import config as ml_config
    from nexusflow.ml.train_purchase import LABEL_DAYS, split_weeks

    spec = importlib.util.spec_from_file_location("quickstart", ROOT / "scripts" / "quickstart.py")
    quickstart = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(quickstart)
    monkeypatch.setattr(ml_config, "get_settings", lambda: SimpleNamespace(data_mode="synthetic"))
    split = ml_config.load("purchase").split
    # the first day is partial, and the last seven have no label yet
    days = [date(2026, 1, 1) + timedelta(days=i) for i in range(quickstart.MIN_DAYS - LABEL_DAYS - 1)]
    split_weeks(
        days[:: split["snapshot_step_days"]], split["val_snapshots"], split["test_snapshots"], 1
    )  # must not raise


def test_gates_on_lift_and_baselines():
    policy = PromotionPolicy(min_lift=2.0, beat_baselines=True)
    good = {"pr_auc": 0.4, "pr_auc_lift": 4.0, "best_baseline_pr_auc": 0.3}
    assert lifecycle.decide(policy, "pr_auc", good, None) == (True, [])
    ok, failed = lifecycle.decide(policy, "pr_auc", {**good, "pr_auc_lift": 1.5, "best_baseline_pr_auc": 0.5}, None)
    assert not ok and len(failed) == 2


def test_edit_features_are_identical_for_training_rows_and_api_requests():
    from nexusflow.api.live import edit_in
    from nexusflow.api.scoring import EditIn
    from nexusflow.ml.features import EDIT_COLUMNS, EDIT_REQUEST, edit_frame

    attributes = {"wiki": "enwiki", "title": "Kafka", "namespace": 0, "user_key": "ab", "user_kind": "temporary",
                  "minor": False, "is_new": False, "old_len": 200, "new_len": 50, "comment_len": 0,
                  "section_edit": False}  # fmt: skip
    request = EditIn(**edit_in({"order_id": "enwiki:1", "attributes": attributes}))
    assert (request.user_id, request.page_id) == ("enwiki:ab", "enwiki:Kafka")  # keys as in dbt's stg_page_edits
    warehouse = {"user_kind": "temporary", "is_minor": False, "is_new_page": False, "old_len": 200, "new_len": 50,
                 "comment_len": 0, "is_section_edit": False}  # fmt: skip
    online = pd.DataFrame([request.model_dump()])[EDIT_REQUEST].assign(user_edits_24h=[3], page_edits_24h=[None])
    offline = pd.DataFrame([{**warehouse, "user_edits_24h": 3.0}])
    pd.testing.assert_frame_equal(edit_frame(online), edit_frame(offline))
    row = edit_frame(online).iloc[0]
    assert list(row.index) == EDIT_COLUMNS
    assert (row["delta_bytes"], row["size_ratio"], row["user_known"], row["page_known"]) == (-150, 0.25, 1, 0)


# --- rollback ----------------------------------------------------------------------------------------------


@pytest.fixture
def registry(tmp_path):
    from mlflow import MlflowClient

    uri = f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}"
    client = MlflowClient(tracking_uri=uri, registry_uri=uri)
    client.create_registered_model("m")
    for _ in range(3):
        client.create_model_version("m", source=(tmp_path / "model").as_uri())
    return client


def test_promote_and_rollback_walk_the_champion_history(registry):
    assert lifecycle.champion("m", registry) is None
    with pytest.raises(LookupError):
        lifecycle.rollback("m", client=registry)
    lifecycle.set_champion("m", "1", "first", registry)
    lifecycle.set_champion("m", "2", "better", registry)
    lifecycle.promote("m", "3", registry)
    assert lifecycle.champion("m", registry) == "3"
    assert lifecycle.rollback("m", client=registry) == "2"
    assert lifecycle.champion("m", registry) == "2"
    assert lifecycle.rollback("m", to_version="1", client=registry) == "1"
    with pytest.raises(ValueError, match="already the champion"):
        lifecycle.rollback("m", to_version="1", client=registry)
    hist = lifecycle.history("m", registry)
    assert [h["version"] for h in hist] == ["1", "2", "3", "2", "1"]
    assert hist[-1]["reason"] == "rollback from v2"


def test_rollback_to_a_missing_version_fails_without_moving_the_champion(registry):
    import mlflow

    lifecycle.set_champion("m", "1", "first", registry)
    with pytest.raises(mlflow.exceptions.MlflowException):
        lifecycle.rollback("m", to_version="9", client=registry)
    assert lifecycle.champion("m", registry) == "1"
