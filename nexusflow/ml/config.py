"""Training configuration files (``configs/ml/<model>.toml``): seed, split, candidate models, promotion gates.

The file and its SHA-256 are logged with every training run, so "which settings produced this model?"
has an exact answer and a run can be repeated.
"""

from __future__ import annotations

import hashlib
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from nexusflow.config import ROOT, get_settings

CONFIG_DIR = ROOT / "configs" / "ml"
METRICS = {"pr_auc", "roc_auc", "f1", "precision", "recall"}


@dataclass(frozen=True)
class PromotionPolicy:
    """Gates a challenger must pass, all on the test window, before it replaces the champion."""

    min_primary_metric: float = 0.0
    min_improvement: float = 0.0
    max_brier: float = 1.0
    max_ece: float = 1.0
    min_lift: float = 0.0  # PR-AUC divided by the positive rate, which is what a no-skill model scores
    beat_baselines: bool = False


@dataclass(frozen=True)
class TrainingConfig:
    name: str
    seed: int
    primary_metric: str
    split: dict[str, float]
    promotion: PromotionPolicy
    models: dict[str, dict[str, Any]]
    path: Path | None = None
    sha256: str = ""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


def parse(name: str, text: str, path: Path | None = None) -> TrainingConfig:
    data = tomllib.loads(text)
    unknown = set(data) - {"seed", "primary_metric", "split", "promotion", "models"}
    if unknown:
        raise ValueError(f"{name}: unknown keys {sorted(unknown)}")
    metric = data.get("primary_metric", "pr_auc")
    if metric not in METRICS:
        raise ValueError(f"{name}: primary_metric must be one of {sorted(METRICS)}")
    if not data.get("models"):
        raise ValueError(f"{name}: no [models.*] sections")
    return TrainingConfig(
        name=name,
        seed=int(data.get("seed", 42)),
        primary_metric=metric,
        split=dict(data.get("split", {})),
        promotion=PromotionPolicy(**data.get("promotion", {})),
        models={k: dict(v) for k, v in data["models"].items()},
        path=path,
        sha256=hashlib.sha256(text.encode("utf-8")).hexdigest(),
        raw=data,
    )


def load(name: str, path: str | Path | None = None) -> TrainingConfig:
    """``path``, or the model's own file; with generated data its ``<name>.synthetic.toml`` if there is one."""
    p = Path(path) if path else CONFIG_DIR / f"{name}.toml"
    if not path and get_settings().data_mode == "synthetic" and (own := p.with_suffix(".synthetic.toml")).exists():
        p = own
    return parse(name, p.read_text(encoding="utf-8"), p)
