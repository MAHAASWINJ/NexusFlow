"""Card fraud on real, labelled transactions (ULB / Worldline, September 2013, European cardholders).

The dataset publishes the amount and 28 anonymized components of the original features. It has no cardholder,
merchant or raw attributes, so there is nothing to look up in Feast: every input arrives with the request.
For the same reason the model cannot score other shops' payments, and its results say nothing about them.

Split by time over the two days. Exact repeats of a transaction (0.4 % of rows) are kept in training but
removed from later parts when an identical row was already seen, so the model is not tested on memorized rows.

    python -m nexusflow.ml.train_cards
"""

from __future__ import annotations

import logging

from nexusflow.ml import config as ml_config
from nexusflow.ml import experiment
from nexusflow.ml.common import query_df, utc
from nexusflow.ml.features import CARD_COLUMNS, card_frame
from nexusflow.ml.lifecycle import Promotion

MODEL_NAME = "card-fraud-detector"


def load_training_data(cfg: ml_config.TrainingConfig) -> tuple[experiment.Splits, dict[str, object]]:
    df = query_df(
        f"SELECT transaction_id, transaction_ts, {', '.join(CARD_COLUMNS)}, label_is_fraud AS label "
        "FROM features.feat_card_transactions WHERE label_is_fraud IS NOT NULL ORDER BY transaction_ts, transaction_id"
    )
    if df.empty:
        raise ValueError("no card transactions: run `python -m nexusflow.events.publish --mode backfill` first")
    repeats = df.duplicated(CARD_COLUMNS, keep="first")
    n = len(df)
    test_at = int(n * (1 - cfg.split["test_fraction"]))
    val_at = int(test_at * (1 - cfg.split["val_fraction"]))

    def part(a: int, b: int) -> experiment.Part:
        d = df.iloc[a:b]
        d = d if a == 0 else d[~repeats.iloc[a:b]]
        return experiment.Part(card_frame(d), d["label"].to_numpy(int), utc(d["transaction_ts"]))

    splits = experiment.Splits(part(0, val_at), part(val_at, test_at), part(test_at, n))
    return splits, {"feature_service": "none: all inputs arrive with the request",
                    "source": "ULB credit card fraud dataset (mlg-ulb/creditcardfraud), DbCL 1.0",
                    "repeated_rows_removed": int(repeats.iloc[val_at:].sum())}  # fmt: skip


def train(cfg: ml_config.TrainingConfig | None = None) -> Promotion:
    cfg = cfg or ml_config.load("cards")
    data, params = load_training_data(cfg)
    return experiment.run(
        MODEL_NAME, data, cfg, params=params,
        baselines={"largest_amount": lambda X: X["amount"].to_numpy(float),
                   "single_component_v14": lambda X: -X["v14"].to_numpy(float)},
    )  # fmt: skip


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(train())
