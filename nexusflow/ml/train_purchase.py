"""Purchase propensity: will a customer buy within the next 7 days?

Rows are weekly snapshots of `feat_customer_daily`; features come from Feast's point-in-time join
(``purchase_model_v1``). A row's label covers the 7 days after its snapshot, so parts next to each other would
share outcomes: a week is left out between train, validation and test.

    python -m nexusflow.ml.train_purchase [--config configs/ml/purchase.toml]
"""

from __future__ import annotations

import argparse
import logging
from datetime import timedelta

import pandas as pd

from nexusflow.features.store import get_store
from nexusflow.ml import config as ml_config
from nexusflow.ml import experiment
from nexusflow.ml.common import query_df, utc
from nexusflow.ml.features import purchase_frame
from nexusflow.ml.lifecycle import Promotion

MODEL_NAME = "purchase-propensity"
LABEL_DAYS = 7


def split_weeks(days: list, val_weeks: int, test_weeks: int, step_days: int) -> tuple[list, list, list]:
    """(train, validation, test) snapshot days, with every label window closed before the next part begins."""
    gap = timedelta(days=LABEL_DAYS)
    test = days[-test_weeks:]
    earlier = [d for d in days if d + gap < test[0]]
    val = earlier[-val_weeks:]
    train = [d for d in earlier if val and d + gap < val[0]]
    if len(train) < 3 or len(val) < val_weeks or len(test) < test_weeks:
        raise ValueError(f"{len(days)} labelled snapshots, {step_days} days apart, are too few to train and test on")
    return train, val, test


def load_training_data(cfg: ml_config.TrainingConfig) -> tuple[experiment.Splits, dict[str, object]]:
    step = int(cfg.split.get("snapshot_step_days", 7))
    rows = query_df(
        "SELECT customer_id, feature_ts AS event_timestamp, snapshot_date, label_purchase_next_7d AS label "
        "FROM features.feat_customer_daily WHERE label_purchase_next_7d IS NOT NULL AND "
        "(SELECT max(snapshot_date) FROM features.feat_customer_daily WHERE label_purchase_next_7d IS NOT NULL) "
        "- snapshot_date IN (SELECT generate_series(0, 5000, %s)) ORDER BY snapshot_date, customer_id",
        (step,),
    )
    if rows.empty:
        raise ValueError("no labelled customer snapshots; load history first")
    rows["event_timestamp"] = utc(rows["event_timestamp"])
    days = sorted(rows["snapshot_date"].unique())
    parts = split_weeks(days, int(cfg.split["val_snapshots"]), int(cfg.split["test_snapshots"]), step)
    store = get_store()
    hist = store.get_historical_features(
        entity_df=rows[["customer_id", "event_timestamp"]], features=store.get_feature_service("purchase_model_v1")
    ).to_df()
    hist["event_timestamp"] = utc(hist["event_timestamp"])
    data = rows.merge(hist, on=["customer_id", "event_timestamp"], how="left")

    def part(selected: list) -> experiment.Part:
        d: pd.DataFrame = data[data["snapshot_date"].isin(selected)]
        return experiment.Part(purchase_frame(d), d["label"].to_numpy(int), d["event_timestamp"])

    return experiment.Splits(*map(part, parts)), {
        "feature_service": "purchase_model_v1", "snapshots": len(days), "snapshot_step_days": step,
        "gap_days": LABEL_DAYS, "source": "warehouse customer snapshots",
    }  # fmt: skip


def train(cfg: ml_config.TrainingConfig | None = None) -> Promotion:
    cfg = cfg or ml_config.load("purchase")
    data, params = load_training_data(cfg)
    return experiment.run(
        MODEL_NAME, data, cfg, params=params,
        baselines={"most_recent_buyer": lambda X: -X["days_since_last_purchase"].to_numpy(float),
                   "most_frequent_buyer": lambda X: X["purchases_to_date"].to_numpy(float)},
    )  # fmt: skip


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", help="training config (default configs/ml/purchase.toml)")
    print(train(cfg=ml_config.load("purchase", ap.parse_args().config)))
