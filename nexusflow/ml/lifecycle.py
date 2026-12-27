"""Model lifecycle in the MLflow registry: gated promotion, manual promotion, rollback and champion history.

Each registered model has a ``champion`` alias (served by the API) and a ``challenger`` alias (the best
model of the latest training run). A challenger replaces the champion only when it passes every gate of
the training config's ``[promotion]`` policy, with the champion re-scored on the *same* test window.
Every champion change is appended to the registered model's ``champion_history`` tag, which is what
``rollback`` walks back through.

    python -m nexusflow.ml.lifecycle history fraud-detector
    python -m nexusflow.ml.lifecycle promote fraud-detector 3
    python -m nexusflow.ml.lifecycle rollback fraud-detector [--to 2]
"""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import mlflow
from mlflow import MlflowClient

from nexusflow.ml.config import PromotionPolicy

log = logging.getLogger("nexusflow.ml")
CHAMPION, CHALLENGER = "champion", "challenger"
HISTORY_TAG = "champion_history"


@dataclass
class Promotion:
    model_name: str
    version: str
    promoted: bool
    reason: str
    challenger_metric: float
    champion_metric: float | None
    failed_gates: list[str] = field(default_factory=list)


def decide(
    policy: PromotionPolicy, metric: str, challenger: dict[str, float], champion_score: float | None
) -> tuple[bool, list[str]]:
    """Return (promote?, failed gates). Pure, so the gates are unit-tested without a registry."""
    failed = []
    score = challenger[metric]
    if not score >= policy.min_primary_metric:  # also catches NaN
        failed.append(f"{metric} {score:.4f} < floor {policy.min_primary_metric}")
    if challenger.get("brier", 0.0) > policy.max_brier:
        failed.append(f"brier {challenger['brier']:.4f} > {policy.max_brier}")
    if challenger.get("ece", 0.0) > policy.max_ece:
        failed.append(f"ece {challenger['ece']:.4f} > {policy.max_ece}")
    if policy.min_lift and not challenger.get("pr_auc_lift", 0.0) >= policy.min_lift:
        failed.append(f"PR-AUC is {challenger.get('pr_auc_lift', 0.0):.2f}x the positive rate < {policy.min_lift}x")
    if policy.beat_baselines and not challenger["pr_auc"] > challenger["best_baseline_pr_auc"]:
        failed.append(f"pr_auc {challenger['pr_auc']:.4f} <= best baseline {challenger['best_baseline_pr_auc']:.4f}")
    if champion_score is not None and not score > champion_score + policy.min_improvement:
        failed.append(f"{metric} {score:.4f} does not beat champion {champion_score:.4f} by > {policy.min_improvement}")
    return not failed, failed


def _client() -> MlflowClient:
    from nexusflow.config import get_settings

    mlflow.set_tracking_uri(get_settings().mlflow_tracking_uri)
    return MlflowClient()


def history(model_name: str, client: MlflowClient | None = None) -> list[dict[str, Any]]:
    client = client or _client()
    raw = client.get_registered_model(model_name).tags.get(HISTORY_TAG)
    return json.loads(raw) if raw else []


def champion(model_name: str, client: MlflowClient | None = None) -> str | None:
    client = client or _client()
    try:
        return str(client.get_model_version_by_alias(model_name, CHAMPION).version)
    except mlflow.exceptions.MlflowException:
        return None


def set_champion(model_name: str, version: str, reason: str, client: MlflowClient | None = None) -> None:
    client = client or _client()
    client.get_model_version(model_name, version)  # raises if it does not exist
    previous = champion(model_name, client)
    client.set_registered_model_alias(model_name, CHAMPION, version)
    entries = history(model_name, client)
    if previous is not None and not entries:  # champion set before history was kept
        entries.append({"version": previous, "reason": "champion before history was recorded", "at": None})
    entries.append({"version": str(version), "reason": reason, "at": datetime.now(UTC).isoformat(timespec="seconds")})
    # MLflow tag values are limited to 5,000 characters: keep the newest entries
    while len(json.dumps(entries)) > 4500:
        entries.pop(0)
    client.set_registered_model_tag(model_name, HISTORY_TAG, json.dumps(entries))
    client.set_model_version_tag(model_name, version, "promotion", json.dumps({"promoted": True, "reason": reason}))
    log.info("%s: champion v%s -> v%s (%s)", model_name, previous, version, reason)


def promote(model_name: str, version: str, client: MlflowClient | None = None) -> None:
    """Manual promotion (CLI, API and dashboard): no gates, recorded in the history."""
    set_champion(model_name, str(version), "manual promotion", client)


def rollback(model_name: str, to_version: str | None = None, client: MlflowClient | None = None) -> str:
    """Make an earlier champion the champion again: ``to_version``, or the one before the current one."""
    client = client or _client()
    current = champion(model_name, client)
    if to_version is None:
        earlier = [e["version"] for e in history(model_name, client) if e["version"] != current]
        if not earlier:
            raise LookupError(f"{model_name}: no earlier champion to roll back to")
        to_version = earlier[-1]
    if str(to_version) == current:
        raise ValueError(f"{model_name} v{to_version} is already the champion")
    set_champion(model_name, str(to_version), f"rollback from v{current}", client)
    return str(to_version)


def register_and_promote(
    model_name: str,
    run_id: str,
    artifact_path: str,
    metric: str,
    challenger_metrics: dict[str, float],
    score_champion: Callable[[str], float],
    policy: PromotionPolicy,
) -> Promotion:
    """Register the run's model, alias it challenger, and promote it if it passes the policy.

    ``score_champion(model_uri) -> float`` evaluates the current champion on the new test window.
    """
    client = _client()
    mv = mlflow.register_model(f"runs:/{run_id}/{artifact_path}", model_name)
    client.set_registered_model_alias(model_name, CHALLENGER, mv.version)
    current = champion(model_name, client)
    champion_score = None if current is None else float(score_champion(f"models:/{model_name}@{CHAMPION}"))
    promoted, failed = decide(policy, metric, challenger_metrics, champion_score)
    score = challenger_metrics[metric]
    if current is None:
        reason = f"no champion yet; {metric} {score:.4f}"
    else:
        reason = f"{metric} {score:.4f} vs champion v{current} {champion_score:.4f} on the same test window"
    if failed:
        reason += "; failed: " + "; ".join(failed)
    if promoted:
        set_champion(model_name, str(mv.version), reason, client)
    else:
        client.set_model_version_tag(
            model_name, mv.version, "promotion", json.dumps({"promoted": False, "reason": reason, "metric": metric})
        )
    log.info("%s v%s: %s (%s)", model_name, mv.version, "promoted" if promoted else "kept as challenger", reason)
    return Promotion(model_name, str(mv.version), promoted, reason, score, champion_score, failed)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="python -m nexusflow.ml.lifecycle")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("history").add_argument("model")
    p = sub.add_parser("promote")
    p.add_argument("model")
    p.add_argument("version")
    r = sub.add_parser("rollback")
    r.add_argument("model")
    r.add_argument("--to", dest="to_version")
    args = ap.parse_args(argv)
    if args.cmd == "history":
        print(json.dumps({"champion": champion(args.model), "history": history(args.model)}, indent=2))
    elif args.cmd == "promote":
        promote(args.model, args.version)
        print(f"{args.model}: champion is now v{args.version}")
    else:
        print(f"{args.model}: champion is now v{rollback(args.model, args.to_version)}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    main()
