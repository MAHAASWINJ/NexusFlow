"""Edit-revert risk: will this Wikipedia article edit be reverted?

Trained on real edits and their real outcome (the wiki's ``mw-reverted`` tag), scored on live edits. Facts of
the edit come from ``feat_edits``; what the author and the page did before comes from Feast's point-in-time
join (``edit_model_v1``). ``edit_frame`` builds the inputs here and in the API.

The label says an edit was undone, not that it was vandalism: good-faith edits are reverted too.

Time split: the first day is dropped (its trailing 24-hour features are incomplete), then train, validation,
a gap in which no row is used (most outcomes of its edits were not yet known when the test period began),
and the test period. Reverts have a long tail, about half come later than two days, so labels mean "reverted by
the time the history was read" and the share of edits reverted eventually is higher.

    python -m nexusflow.connectors.run history --days 4
    python -m nexusflow.ml.train_edits
"""

from __future__ import annotations

import logging
from datetime import timedelta
from functools import partial

import pandas as pd

from nexusflow.features.store import get_store
from nexusflow.ml import config as ml_config
from nexusflow.ml import experiment
from nexusflow.ml.common import query_df, utc
from nexusflow.ml.features import EDIT_CATEGORICAL, EDIT_REQUEST, edit_frame
from nexusflow.ml.lifecycle import Promotion

MODEL_NAME = "edit-revert-risk"
UNREGISTERED = ("temporary", "ip")


def load_training_data(cfg: ml_config.TrainingConfig) -> tuple[experiment.Splits, dict[str, object]]:
    s = cfg.split
    edits = query_df(
        f"SELECT edit_id, edited_at AS event_timestamp, user_id, page_id, {', '.join(EDIT_REQUEST)}, "
        "label_reverted AS label FROM features.feat_edits WHERE label_reverted IS NOT NULL AND page_id IS NOT NULL "
        "AND data_mode = 'batch' AND edited_at < now() - make_interval(hours => %s) ORDER BY edited_at, edit_id",
        (int(s["maturity_hours"]),),
    )
    if edits.empty:
        raise ValueError("no edit history: run `python -m nexusflow.connectors.run history` and the pipeline first")
    edits["event_timestamp"] = utc(edits["event_timestamp"])
    edits["user_id"] = edits["user_id"].fillna("hidden")
    begin, end = edits["event_timestamp"].min(), edits["event_timestamp"].max()
    test_from = end - timedelta(hours=s["test_hours"])
    learn_from, learn_to = begin + timedelta(hours=s["warmup_hours"]), test_from - timedelta(hours=s["purge_hours"])
    val_from = learn_to - (learn_to - learn_from) * s["val_fraction"]
    if learn_to <= learn_from:
        raise ValueError(f"history covers {begin} to {end}: too short for warm-up, training, gap and test")
    edits = edits[edits["event_timestamp"] >= learn_from]
    store = get_store()
    hist = store.get_historical_features(
        entity_df=edits[["edit_id", "user_id", "page_id", "event_timestamp"]],
        features=store.get_feature_service("edit_model_v1"),
    ).to_df()
    data = edits.merge(hist.drop(columns=["user_id", "page_id", "event_timestamp"]), on="edit_id", how="left")
    ts = data["event_timestamp"]

    def part(mask: pd.Series) -> experiment.Part:
        d = data[mask]
        return experiment.Part(edit_frame(d), d["label"].to_numpy(int), d["event_timestamp"])

    splits = experiment.Splits(part(ts < val_from), part((ts >= val_from) & (ts < learn_to)), part(ts >= test_from))
    return splits, {"feature_service": "edit_model_v1", "history_from": str(begin), "history_to": str(end),
                    "purge_hours": s["purge_hours"], "source": "Wikimedia Action API (enwiki articles)"}  # fmt: skip


def _kind(kind: str, X: pd.DataFrame) -> pd.Series:
    return X["user_kind"] == kind


def train(cfg: ml_config.TrainingConfig | None = None) -> Promotion:
    cfg = cfg or ml_config.load("edits")
    data, params = load_training_data(cfg)
    return experiment.run(
        MODEL_NAME, data, cfg, categorical=EDIT_CATEGORICAL, params=params,
        baselines={
            "unregistered_author": lambda X: X["user_kind"].isin(UNREGISTERED).to_numpy(float),
            "unregistered_and_size": lambda X: (
                X["user_kind"].isin(UNREGISTERED) * 1e6 - X["delta_bytes"].clip(-1e5, 1e5)
            ).to_numpy(float),
        },
        slices={k: partial(_kind, k) for k in ("registered", "temporary", "bot")},
    )  # fmt: skip


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(train())
