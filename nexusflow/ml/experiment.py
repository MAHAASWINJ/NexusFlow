"""One evaluation protocol for every model trained on real data.

Time-ordered parts, each used for one purpose:

    train       fit the candidates
    calibrate   fit the probability calibration (first half of the validation period)
    select      choose calibration, decision threshold and candidate (second half)
    test        evaluated once, after everything is chosen; compared with the baselines

Baselines are simple rules scored on the same test rows. A model is only promoted when it passes the gates in
its config, which include beating every baseline. PR-AUC gets a bootstrap interval, because a test window with
few positives says less than its point estimate suggests.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.calibration import CalibratedClassifierCV
from sklearn.frozen import FrozenEstimator
from sklearn.metrics import average_precision_score, brier_score_loss

from nexusflow.ml import dataset
from nexusflow.ml.common import (
    SKOPS_TRUSTED_TYPES,
    best_f1_threshold,
    build_model,
    calibration,
    classification_metrics,
    reference_stats,
    setup_mlflow,
)
from nexusflow.ml.config import TrainingConfig
from nexusflow.ml.lifecycle import Promotion, register_and_promote

log = logging.getLogger("nexusflow.ml")
Baseline = Callable[[pd.DataFrame], np.ndarray]


@dataclass
class Part:
    X: pd.DataFrame
    y: np.ndarray
    ts: pd.Series

    def halves(self) -> tuple[Part, Part]:
        k = len(self.y) // 2
        return Part(self.X[:k], self.y[:k], self.ts[:k]), Part(self.X[k:], self.y[k:], self.ts[k:])


@dataclass
class Splits:
    train: Part
    val: Part
    test: Part

    def check(self) -> None:
        """Refuse data that would make the evaluation meaningless."""
        for name in ("train", "val", "test"):
            part: Part = getattr(self, name)
            if part.y.sum() < 10 or part.y.sum() > len(part.y) - 10:
                raise ValueError(
                    f"{name}: {int(part.y.sum())} positives in {len(part.y)} rows; not enough to learn or judge"
                )
        if not self.train.ts.max() <= self.val.ts.min() <= self.val.ts.max() <= self.test.ts.min():
            raise ValueError("parts overlap in time")

    def fingerprint(self) -> dict[str, Any]:
        return dataset.fingerprint({k: (p.X, p.y, p.ts) for k, p in vars(self).items()})


@dataclass
class Candidate:
    name: str
    model: Any
    calibration: str
    threshold: float
    val: dict[str, float]


def calibrate(model: Any, cal: Part, sel: Part) -> tuple[str, Any]:
    """The calibration with the lowest Brier score on rows it was not fitted on; 'none' is a contender."""
    options = {"none": model}
    for method in ("sigmoid", "isotonic"):
        options[method] = CalibratedClassifierCV(FrozenEstimator(model), method=method).fit(cal.X, cal.y)
    scores = {k: brier_score_loss(sel.y, m.predict_proba(sel.X)[:, 1]) for k, m in options.items()}
    best = min(scores, key=lambda k: scores[k])
    return best, options[best]


def fit_candidates(data: Splits, cfg: TrainingConfig, categorical: Sequence[str] = ()) -> list[Candidate]:
    cal, sel = data.val.halves()
    out = []
    for name, params in cfg.models.items():
        fitted = build_model(name, params, cfg.seed, categorical).fit(data.train.X, data.train.y)
        method, model = calibrate(fitted, cal, sel)
        score = model.predict_proba(sel.X)[:, 1]
        threshold = best_f1_threshold(sel.y, score)
        out.append(Candidate(name, model, method, threshold, classification_metrics(sel.y, score, threshold)))
    return out


def select(candidates: list[Candidate], metric: str) -> Candidate:
    """Best on the selection rows; the test window plays no part."""
    return max(candidates, key=lambda c: (np.nan_to_num(c.val[metric], nan=-1.0), c.name))


def bootstrap_pr_auc(y: np.ndarray, score: np.ndarray, rounds: int = 200, seed: int = 0) -> tuple[float, float]:
    """95 % interval of PR-AUC over resampled test rows."""
    rng, out = np.random.default_rng(seed), []
    for _ in range(rounds):
        idx = rng.integers(0, len(y), len(y))
        if 0 < y[idx].sum() < len(idx):
            out.append(average_precision_score(y[idx], score[idx]))
    lo, hi = np.quantile(out, [0.025, 0.975])
    return float(lo), float(hi)


def test_metrics(data: Splits, model: Any, threshold: float, baselines: dict[str, Baseline]) -> dict[str, Any]:
    y, score = data.test.y, model.predict_proba(data.test.X)[:, 1]
    out = classification_metrics(y, score, threshold)
    base = {k: float(average_precision_score(y, f(data.test.X))) for k, f in baselines.items()}
    base["no_skill"] = float(y.mean())
    out["pr_auc_lift"] = out["pr_auc"] / base["no_skill"]
    out["best_baseline_pr_auc"] = max(base.values())
    out["pr_auc_ci_low"], out["pr_auc_ci_high"] = bootstrap_pr_auc(y, score)
    return {"metrics": out, "baselines": base, "score": score}


def run(
    model_name: str,
    data: Splits,
    cfg: TrainingConfig,
    *,
    categorical: Sequence[str] = (),
    baselines: dict[str, Baseline] | None = None,
    params: dict[str, Any] | None = None,
    slices: dict[str, Callable[[pd.DataFrame], pd.Series]] | None = None,
) -> Promotion:
    data.check()
    fp, metric = data.fingerprint(), cfg.primary_metric
    setup_mlflow(model_name)
    with mlflow.start_run(run_name=f"{model_name}-training") as parent:
        mlflow.log_params({
            "seed": cfg.seed, "config_sha256": cfg.sha256[:16], "primary_metric": metric,
            "train_rows": len(data.train.y), "val_rows": len(data.val.y), "test_rows": len(data.test.y),
            "test_starts_at": str(data.test.ts.min()), "features": ",".join(data.train.X.columns),
            **dataset.mlflow_params(fp), **(params or {}),
        })  # fmt: skip
        mlflow.log_dict(fp, "dataset.json")
        mlflow.log_dict(cfg.raw, "training_config.json")
        candidates = fit_candidates(data, cfg, categorical)
        best = select(candidates, metric)
        result = test_metrics(data, best.model, best.threshold, baselines or {})
        m, score = result["metrics"], result["score"]
        mlflow.set_tags({"best_model": best.name, "dataset_sha256": fp["sha256"]})
        for c in candidates:
            log.info("%-20s select %s=%.4f brier=%.4f (%s calibration)",
                     c.name, metric, c.val[metric], c.val["brier"], c.calibration)  # fmt: skip
            with mlflow.start_run(run_name=c.name, nested=True) as run_:
                mlflow.log_params({"model_type": c.name, "calibration": c.calibration, **cfg.models[c.name]})
                mlflow.log_metrics({f"val_{k}": v for k, v in c.val.items()})
                mlflow.set_tags({"model_name": model_name, "decision_threshold": f"{c.threshold:.6f}",
                                 "selected": str(c is best)})  # fmt: skip
                if c is not best:
                    continue
                best_run = run_.info.run_id
                mlflow.log_metrics({f"test_{k}": v for k, v in m.items()})
                mlflow.log_dict(result["baselines"], "baselines.json")
                mlflow.log_dict(calibration(data.test.y, score), "calibration.json")
                if slices:
                    by_slice = {}
                    for name, rule in slices.items():
                        mask = rule(data.test.X).to_numpy(bool)
                        if mask.any() and 0 < data.test.y[mask].sum() < mask.sum():
                            by_slice[name] = classification_metrics(data.test.y[mask], score[mask], c.threshold)
                            by_slice[name]["rows"] = int(mask.sum())
                    mlflow.log_dict(by_slice, "scenarios.json")
                sample = data.val.X  # held out from fitting, so the reference is what serving should look like
                mlflow.log_dict(reference_stats(sample, c.model.predict_proba(sample)[:, 1]), "reference.json")
                mlflow.sklearn.log_model(
                    c.model, name="model", signature=infer_signature(data.test.X, score),
                    input_example=data.test.X.head(3), skops_trusted_types=SKOPS_TRUSTED_TYPES,
                )  # fmt: skip

        def score_champion(uri: str) -> float:
            champion = mlflow.sklearn.load_model(uri)
            return classification_metrics(data.test.y, champion.predict_proba(data.test.X)[:, 1], 0.5)[metric]

        promo = register_and_promote(model_name, best_run, "model", metric, m, score_champion, cfg.promotion)
        mlflow.log_dict(promo.__dict__, "promotion.json")
        log.info("run %s: %s test %s", parent.info.run_id, best.name, {k: round(v, 4) for k, v in m.items()})
        log.info("baselines (test PR-AUC): %s", {k: round(v, 4) for k, v in result["baselines"].items()})
    return promo
