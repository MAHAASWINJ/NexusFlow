# Feature store and machine learning (Phase 5)

## 1. Feature store (Feast 0.68, `nexusflow/features`)

| Object | Definition |
|---|---|
| Entity `customer` | join key `customer_id` |
| Feature view `customer_activity` | 19 activity aggregates (1/7/30 days, to date) from dbt `features.feat_customer_daily`, timestamp `feature_ts`, TTL 2 days |
| Feature view `customer_profile` | customer history (home country, usual device and payment method, purchase amounts, failed payments, tenure) from dbt `features.feat_customer_profile` |
| Feature services | `purchase_model_v1` (customer_activity), `fraud_model_v1` (customer_profile) |
| Offline store | PostgreSQL (`features` schema): point-in-time joins for training |
| Online store | PostgreSQL (`feast_online` schema): latest values for serving, filled by `materialize` |
| Registry | SQL registry in PostgreSQL |

The repository configuration is built in code from `.env` (`nexusflow/features/store.py`), so no
credentials live in a `feature_store.yaml`. A feature row with `feature_ts = D + 1 00:00 UTC`
describes activity up to the end of day D, so a point-in-time join at time *t* only ever sees days
that ended before *t* (`test_historical_features_are_point_in_time` checks Feast does exactly this).

```bash
python -m nexusflow.features.store apply         # register / update definitions
python -m nexusflow.features.store materialize   # refresh the online store (hourly flow)
```

## 2. Models

Candidates, hyperparameters, seed, split and promotion gates are set in **training config files**,
[`configs/ml/purchase.toml`](../configs/ml/purchase.toml) and [`configs/ml/fraud.toml`](../configs/ml/fraud.toml),
not in code. A different file can be passed with `--config`.

### Purchase propensity: will a customer buy in the next 7 days?

- **Rows:** customer-day snapshots whose 7-day label window is complete in the data.
- **Features:** `purchase_model_v1` via Feast's point-in-time join.
- **Split:** by time: the latest 20 % of snapshot days are the holdout. A random split would leak
  information between neighbouring days of the same customer.
- **Candidates:** logistic regression (scaled), random forest, histogram gradient boosting. The decision
  threshold maximizes F1 on training data only.
- **Primary metric:** PR-AUC.

### Fraud detection: is a completed payment an account takeover?

- **Rows:** completed payments whose delayed fraud label has arrived.
- **Features:** the transaction itself (amount, hour, method, device, country, failed attempts on
  the order, session views / cart additions / time to payment) plus the customer's history from
  `fraud_model_v1` as of the payment time; derived comparisons (foreign country, unusual device or
  method, amount relative to the customer's average and maximum) come from
  `nexusflow.ml.features.fraud_frame`, which the API uses too.
- **Split:** by time: train, then validation, then an untouched test window.
- **Candidates:** random forest, histogram gradient boosting and logistic regression (supervised), and an
  isolation-forest baseline that never sees labels and is never promoted.
- **Selection:** each candidate's threshold maximizes F1 on validation, and the candidate with the best
  *validation* PR-AUC is chosen. The test window plays no part in the choice; the selected model is then
  refitted on train + validation and evaluated on test once.
- **Metrics:** precision, recall, F1 at the chosen threshold, PR-AUC, ROC-AUC, Brier score, expected
  calibration error, and the same metrics per fraud scenario (section 4).

### Why no class weighting

Both configs originally used `class_weight="balanced"`. Comparing on the same data showed it hurt:

| | Weighted ECE | Unweighted ECE | Weighted PR-AUC | Unweighted PR-AUC |
|---|---|---|---|---|
| Purchase, best candidate (test) | 0.176 | 0.040 | 0.956 | 0.958 |
| Fraud, random forest (validation) | 0.024 | 0.015 | 0.937 | 0.952 |

For purchase propensity, buyers are the *majority* class (77–82 %), so "balancing" pushed every
probability away from the observed rate. Since the threshold is tuned separately, the weighting bought
nothing. All candidates now train unweighted.

## 3. MLflow tracking, registry and lifecycle

MLflow writes runs and the registry to the `mlflow` PostgreSQL database and artifacts to
`data/mlartifacts` (no tracking server process). Every training run logs:

| What | Where in MLflow |
|---|---|
| Config: seed, primary metric, the whole config file, its SHA-256 | params `seed`, `config_sha256`; artifact `training_config.json` |
| **Dataset version:** content hash of the exact feature values, labels and timestamps, rows and positives per split, the time range of each split | params `dataset_sha256`, `dataset_rows`, `train_from` … `test_to`; tag `dataset_sha256` (full); artifact `dataset.json` |
| Validation and test metrics for every candidate | nested runs, `val_*` and `test_*` |
| Reliability curve and expected calibration error | `calibration.json`, metric `test_ece` |
| Fraud scenario metrics | `scenarios.json`, metrics `scenario_*_recall` |
| Model with signature and input example (skops format), drift reference, feature importances | `model/`, `reference.json`, `feature_importance.json` |

### Promotion gates

The selected model becomes `challenger`. It replaces the `champion` only if it passes **every** gate in
the config's `[promotion]` section, all on the test window:

| Gate | Purchase | Fraud |
|---|---|---|
| Primary metric floor (above the no-skill PR-AUC, which equals the positive rate) | 0.90 | 0.50 |
| Brier score at most | 0.15 | 0.05 |
| Expected calibration error at most | 0.10 | 0.05 |
| Beats the champion, re-scored on the same window, by more than | 0.0 | 0.0 |

The decision, the reason and every failed gate are stored as a model-version tag and shown in the
dashboard. The gate logic is a pure function (`nexusflow.ml.lifecycle.decide`) with unit tests.

### Rollback and champion history

Every champion change (gated, manual or rollback) is appended to the registered model's
`champion_history` tag. Rollback returns the champion to the previous entry, or to a named version:

```bash
python -m nexusflow.ml.train_purchase            # or --config path/to/other.toml
python -m nexusflow.ml.train_fraud
python -m nexusflow.ml.lifecycle history fraud-detector
python -m nexusflow.ml.lifecycle rollback fraud-detector          # previous champion
python -m nexusflow.ml.lifecycle rollback fraud-detector --to 2   # a specific version
python -m nexusflow.ml.lifecycle promote fraud-detector 5
```

The same operations exist in the API (`GET /api/v1/models/{name}/history`, `POST .../rollback` and
`.../promote`, admin only) and as a **Roll back** button on the dashboard's Model registry page. The
API serves the new champion within a minute (the champion alias is re-checked at most every 60 s).

### Verification

| Property | Test | Result |
|---|---|---|
| Same config + same data give the same model | `tests/unit/test_mlops.py` (both trainers, run twice) | same model choice, thresholds and metrics; scores and metrics equal to a relative 1e-12 (forests average trees on 2 threads, so the last bits can differ) |
| On the live warehouse | `train_fraud` re-run on unchanged data before the config change | PR-AUC 0.8702, identical to the earlier run |
| Dataset hash changes with any value, label or split | `test_dataset_fingerprint_is_stable_and_sensitive_to_any_change` | passed |
| Gates | `test_promotion_gates` | passed |
| Rollback walks the history; a missing version leaves the champion unchanged | 2 unit tests on a throwaway SQLite registry | passed |
| Rollback through the API moves what the serving code loads, then restores it; service tokens get 403 | `tests/integration/test_mlops.py` | passed |
| **Training–serving consistency:** online features (through the API's own `online_features`) equal Feast's offline point-in-time features at the same moment, and so do the model inputs built from them | `tests/integration/test_mlops.py` (12 customers, both feature services) | passed |

## 4. Results

Measured on 2026-12-26 on a 14-day synthetic backfill (seed 7, about 205,000 ingest records, 2,000
customers), on the time-based holdouts described above. Exact runs are in MLflow (experiments
`purchase-propensity` and `fraud-detection`).

### Purchase propensity (champion v5; holdout from 2026-12-18; 11,266 training rows, 3,999 test rows; dataset `4221a9407e8ade70`)

Base rate: 82 % of the holdout's customer-days are followed by a purchase within 7 days, so a random
model already scores PR-AUC 0.82; ROC-AUC and calibration are the more telling numbers.

| Model | ROC-AUC | PR-AUC | Precision | Recall | F1 | Brier | ECE |
|---|---|---|---|---|---|---|---|
| Logistic regression | 0.808 | 0.952 | 0.966 | 0.655 | 0.781 | 0.131 | 0.056 |
| Random forest | 0.831 | 0.958 | 0.974 | 0.617 | 0.755 | 0.120 | 0.050 |
| **Gradient boosting (champion v5)** | 0.833 | **0.958** | 0.974 | 0.639 | 0.772 | 0.121 | 0.040 |

v5 replaced v2 (PR-AUC 0.9584 vs 0.9575 re-scored on the same holdout) and passed the calibration
gate that every class-weighted candidate had failed (ECE 0.18–0.21; that run's challenger v4 was kept
out by the gate).

### Fraud detection (champion v5; test window from 2026-12-22 17:16 UTC; 7,051 / 1,763 / 2,939 train / validation / test payments; dataset `68e9fb86feaf2d3b`)

Base rate: 2.8 % of labelled payments in the test window are fraud.

| Model | Validation PR-AUC | ROC-AUC | PR-AUC | Precision | Recall | F1 | Brier | ECE |
|---|---|---|---|---|---|---|---|---|
| Isolation forest (unsupervised baseline) | 0.441 | 0.861 | 0.356 | 0.257 | 0.530 | 0.346 | — | — |
| Logistic regression | 0.938 | 0.990 | 0.868 | 0.849 | 0.747 | 0.795 | 0.009 | 0.005 |
| Gradient boosting | 0.938 | 0.989 | 0.888 | 0.838 | 0.807 | 0.822 | 0.008 | 0.007 |
| **Random forest (champion v5)**, threshold 0.273 | **0.952** | 0.988 | **0.902** | 0.769 | 0.843 | 0.805 | 0.009 | 0.015 |

The random forest was selected on validation. Gradient boosting would have been marginally better on
F1 in the test window, but choosing by test would leak the test set into the decision. The isolation
forest's scores are anomaly scores, not probabilities, so Brier and ECE do not apply to it.

**Scenarios** (test window, champion v5 at its threshold):

| Scenario | Payments | Frauds | Recall | Precision | Flagged |
|---|---|---|---|---|---|
| Foreign country (customer with history) | 269 | 57 | 0.89 | 0.85 | 22 % |
| Unusual device | 410 | 57 | 0.91 | 0.84 | 15 % |
| Amount ≥ 3× the customer's average | 345 | 43 | 0.91 | 0.78 | 14 % |
| ≥ 2 failed attempts on the order | 36 | 28 | 1.00 | 0.78 | 100 % |
| Night (00–06 h) | 208 | 4 | 0.75 | 0.50 | 3 % |
| **Everyday** (home country, usual device) | 2,332 | 7 | **0.57** | 0.31 | 0.6 % |
| New customer (no history) | 0 | 0 | — | — | — |

The scenarios show what the average hides: fraud that looks like the customer's normal behaviour is
caught little more than half the time (4 of 7). The test window contains no payment from a customer
without history, so that scenario is untested.

**Calibration:** 94 % of test payments score below 0.1, where the observed fraud rate is 0.2 %
against a mean score of 0.9 %. Above 0.5 every payment in the test window was fraud, so the model is
under-confident at the top. Those bins hold only 12–19 payments each.

### A generator flaw found by the first training run

The first fraud model scored PR-AUC 1.000 on its holdout. Investigation showed the synthetic data,
not the model, was at fault: every fraud session came from a foreign country while legitimate
customers never left theirs, so one feature separated the classes perfectly (feature importance
0.32; 97.6 % of frauds vs 8.6 % of legitimate payments abroad). The generator now lets legitimate
customers travel (6 % of sessions) and switch devices (12 %), routes 30 % of fraud through a proxy in
the victim's country, and lets 40 % of fraudsters buy ordinary products. The platform was
regenerated from scratch and both models retrained.

This also exercised the promotion rule: re-scored on the new holdout, the old fraud champion (v1)
reached only PR-AUC 0.645, so v2 (0.870) was promoted automatically.

## 5. Limitations

- Labels are synthetic: the generator decides who commits fraud, using rules a model can partly
  learn back (foreign country, new device, expensive items, failed attempts). Real fraud adapts to
  the model; these scores are much higher than real-world fraud detection achieves.
- The fraud scenarios are slices of the held-out time window, not independently generated datasets
  (the brief asked for the latter). An independently seeded evaluation set would need the whole
  pipeline (customer history, Feast) replayed for it; that is not built.
- Fraud labels cover completed payments only; blocked or abandoned fraud attempts are unlabelled.
- Customer history features are daily snapshots, so activity earlier on the same day as a payment
  is not yet in the profile (consistent between training and serving, which the consistency test checks).
- The purchase model's label (any purchase in 7 days) is coarse; revenue-weighted targets would
  suit campaign planning better.
- No probability recalibration step (Platt or isotonic): calibration is measured and gated, not corrected.
