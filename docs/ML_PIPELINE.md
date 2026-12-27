# Feature store and machine learning

Three models are trained on real, labelled data. A fourth exists only for generated test data.

| Model | Question | Data and labels | In service |
|---|---|---|---|
| `edit-revert-risk` | Will this Wikipedia article edit be undone? | English Wikipedia edits, tag `mw-reverted` | yes, on every live edit it covers |
| `card-fraud-detector` | Is this card payment fraudulent? | ULB / Worldline, 2013, confirmed fraud labels (DbCL 1.0) | yes, on request: `POST /api/v1/predict/card` |
| `purchase-propensity` | Will this customer buy within 7 days? | Online Retail II, UCI (CC BY 4.0) | **no: it did not beat its baseline** |
| `fraud-detector` | tests only | generated | only with `DATA_MODE=synthetic` |

What these models are not:
- A reverted edit is not vandalism or fraud. Good-faith edits are reverted too.
- The card model knows 28 anonymised components of one 2013 dataset. It cannot score your shop's payments, and its
  results say nothing about them.
- A live prediction has no result until its outcome is known. The dashboard keeps the two apart.

## 1. Evaluation protocol

Every model uses `nexusflow/ml/experiment.py`; candidates, seed, split and gates are in `configs/ml/*.toml`.

| Period, in time order | Used for |
|---|---|
| train | fit logistic regression, random forest and gradient boosting |
| validation, first half | fit the probability calibration (none, sigmoid or isotonic) |
| validation, second half | choose calibration, threshold (best F1) and model (best PR-AUC) |
| test | scored once, after every choice, next to the baselines |

- **No leakage through time.** A row only uses features from before it, joined by Feast at that moment. Where a label
  covers a period, a gap separates the parts.
- **Baselines** are simple rules on the same test rows. A model that does not beat all of them is not promoted.
- **PR-AUC decides**, because the positives are rare: a random model scores the share of positives, not 0.5. The
  95 % interval comes from resampling the test rows.

## 2. Results

Measured on 27 December 2026 on the test period only.

### Edit revert risk

115,380 / 36,090 / 99,280 edits for train, validation and test, from four days of English Wikipedia (20 to 24
December 2026, 410,319 article edits). The first day only warms up the 24-hour features, and twelve hours before the
test period are left out. In the test period 4.7 % of the edits were reverted.

| | PR-AUC | ROC-AUC | Precision | Recall | F1 | False positive rate | Brier | ECE |
|---|---|---|---|---|---|---|---|---|
| **Random forest (v1, in service)** | **0.283** (0.269 to 0.296) | 0.823 | 0.349 | 0.346 | 0.347 | 0.032 | 0.039 | 0.006 |
| Baseline: unregistered author, then most text removed | 0.172 | | | | | | | |
| Baseline: unregistered author | 0.142 | | | | | | | |
| No skill | 0.047 | | | | | | | |

| | Flagged | Not flagged |
|---|---|---|
| Reverted | 1,610 | 3,049 |
| Kept | 3,003 | 91,618 |

**About one flag in three is right, and it finds about one revert in three.** The probabilities are usable as such:
among edits scored 0.3 to 0.4, 36 % were reverted.

The result depends strongly on who edits:

| Author | Edits | Reverted | PR-AUC | Precision | Recall |
|---|---|---|---|---|---|
| Temporary (unregistered) | 9,605 | 24.0 % | 0.433 | 0.354 | 0.678 |
| Registered | 74,740 | 3.1 % | 0.101 | 0.308 | 0.019 |
| Bot | 14,935 | 0.3 % | 0.048 | 0.043 | 0.043 |

At its threshold the model hardly ever flags a registered author, so it misses 98 % of their reverted edits. On
validation the PR-AUC was 0.379. The drop to 0.283 on the next day is the more realistic number.

### Card fraud

89,121 / 28,565 / 37,912 rows for train, validation and test, from 161,967 card payments. 98 test payments are
fraudulent (0.26 %). Exact repeats of an earlier row were removed from validation and test.

| | PR-AUC | ROC-AUC | Precision | Recall | F1 | False positive rate | Brier | ECE |
|---|---|---|---|---|---|---|---|---|
| **Gradient boosting (v1, in service)** | **0.802** (0.722 to 0.874) | 0.983 | 0.721 | 0.816 | 0.766 | 0.0008 | 0.0008 | 0.0005 |
| Baseline: component 14 alone | 0.700 | | | | | | | |
| Baseline: largest amount | 0.003 | | | | | | | |
| No skill | 0.003 | | | | | | | |

| | Flagged | Not flagged |
|---|---|---|
| Fraud | 80 | 18 |
| Legitimate | 31 | 37,783 |

One published component alone reaches 0.700, so much of the difficulty was already solved when the dataset was made.

### Purchase propensity

35,760 / 6,006 / 8,473 weekly customer snapshots; 11.6 % of the test snapshots are followed by a purchase.

| | PR-AUC | ROC-AUC | Precision | Recall | F1 | False positive rate | Brier | ECE |
|---|---|---|---|---|---|---|---|---|
| Gradient boosting (v1, **not promoted**) | 0.339 (0.308 to 0.369) | 0.744 | 0.303 | 0.540 | 0.388 | 0.164 | 0.089 | 0.013 |
| **Baseline: most frequent buyer** | **0.346** | | | | | | | |
| No skill | 0.116 | | | | | | | |

Counting a customer's past purchases does as well as the model. It was not tuned further, because that would mean
choosing it by its test result. The dashboard says "No model in service".

## 3. Features (Feast)

| Feature service | Entities | Used by |
|---|---|---|
| `edit_model_v1` | author, page: activity in the last 24 hours, refreshed hourly | edit-revert-risk |
| `purchase_model_v1` | customer: activity over 1, 7 and 30 days | purchase-propensity |
| `fraud_model_v1` | customer profile | fraud-detector (generated data) |

dbt builds the tables, PostgreSQL is both the offline and the online store. A row stamped `feature_ts` only describes
what happened before that time, and a dbt test checks it. The card dataset has no customer, so that model has nothing
to look up.

```bash
python -m nexusflow.features.store apply
python -m nexusflow.features.store materialize      # hourly with orchestration
```

**Training and serving use the same functions** (`nexusflow/ml/features.py`) and the same feature service.
`tests/integration/test_mlops.py` checks that online features equal the offline ones at the same moment.
For the live model it does so for up to 200 recent authors and pages.

## 4. Serving

- The live consumer scores each new edit on English Wikipedia articles, in small batches. Other wikis and
  namespaces are ingested but not scored, because the model was not trained on them.
- Each prediction is stored with the model version, inputs, probability, decision, latency, the time of the edit and
  whether the author and page were found in the feature store.
- The API checks for a new champion once a minute.

## 5. Tracking, promotion and rollback

MLflow stores every run: parameters, a hash of the exact data, metrics per candidate, baselines, the calibration
curve, results per group, and the model.

A new version becomes champion only if it passes every gate in its config: enough lift over chance, better than every
baseline, small enough calibration error, and better than the current champion on the same test rows. Otherwise it
stays a challenger, and the dashboard shows which gate failed.

```bash
python -m nexusflow.ml.train_edits                 # also: train_cards, train_purchase
python -m nexusflow.ml.lifecycle history edit-revert-risk
python -m nexusflow.ml.lifecycle rollback edit-revert-risk [--to 2]
python -m nexusflow.ml.lifecycle promote edit-revert-risk 3
```

The API and the Model registry page offer the same to administrators.

## 6. Outcomes and monitoring

| Kind | Where it comes from |
|---|---|
| Live prediction | the model, at the time of the edit |
| Confirmed outcome | Wikimedia's revert tag, or an authorized user (`POST /api/v1/outcomes`, also on the Edit risk page) |
| Historical label | downloaded history and public datasets, used for training |
| Synthetic label | the generator |

Precision and recall on live predictions are reported only for edits old enough for their outcome to be settled (72
hours), and only once there are 500 of them with at least 20 reverts. Until then the dashboard shows how many are
waiting. Drift compares recent inputs and scores with the training reference ([monitoring.md](monitoring.md)).

## 7. Limitations

- **Late reverts.** About half of all reverts come more than two days after the edit. The training label means
  "reverted by the time the history was read", so the true share is higher.
- **Four days of history.** The edit model has seen no season, holiday or news event.
- **Hourly features.** What an author did in the last minutes is not known to the model.
- **Old data.** The card and retail data are from 2009 to 2013.
