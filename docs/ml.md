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

### Purchase propensity: will a customer buy in the next 7 days?

- **Rows:** customer-day snapshots whose 7-day label window is complete in the data.
- **Features:** `purchase_model_v1` via Feast's point-in-time join.
- **Split:** by time: the latest 20 % of snapshot days are the holdout. A random split would leak
  information between neighbouring days of the same customer.
- **Candidates:** logistic regression (scaled), random forest, histogram gradient boosting, all with
  class weighting; the decision threshold maximizes F1 on training data only.
- **Primary metric:** PR-AUC (positives are a minority).

### Fraud detection: is a completed payment an account takeover?

- **Rows:** completed payments whose delayed fraud label has arrived.
- **Features:** the transaction itself (amount, hour, method, device, country, failed attempts on
  the order, session views / cart additions / time to payment) plus the customer's history from
  `fraud_model_v1` as of the payment time; derived comparisons (foreign country, unusual device or
  method, amount relative to the customer's average and maximum) come from
  `nexusflow.ml.features.fraud_frame`, which the API uses too.
- **Split:** by time: train, then validation (threshold selection), then an untouched test window.
- **Models:** random forest (supervised, class-balanced) and an isolation-forest baseline that never
  sees labels.
- **Metrics:** precision, recall, F1 at the chosen threshold, PR-AUC, ROC-AUC.

## 3. MLflow tracking and registry

MLflow writes runs and the registry to the `mlflow` PostgreSQL database and artifacts to
`data/mlartifacts` (no tracking server process). Each training run logs parameters, holdout
metrics, the model with its signature and an input example, `reference.json` (training feature
and score distributions for drift monitoring) and, for fraud, feature importances.

Promotion rule (`nexusflow/ml/common.py`): the best new model becomes `challenger`; it is promoted
to `champion` only if it beats the current champion on the new holdout set, with the champion
re-scored on that same set. The decision and reason are stored as a model-version tag and shown
in the dashboard, where a version can also be promoted manually.

```bash
python -m nexusflow.ml.train_purchase
python -m nexusflow.ml.train_fraud
```

## 4. Results

Measured on 2026-12-26 on a 14-day synthetic backfill (seed 7, about 205,000 ingest records, 2,000
customers), all on the time-based holdouts described above. Exact runs are in MLflow
(experiments `purchase-propensity` and `fraud-detection`).

### Purchase propensity (holdout: snapshot days from 2026-12-18; 11,266 training rows, 3,999 test rows)

Base rate: 77 % of active customer-days are followed by a purchase within 7 days, so PR-AUC starts at
0.77 for a random model; ROC-AUC is the more telling number here.

| Model | ROC-AUC | PR-AUC | Precision | Recall | F1 | Brier |
|---|---|---|---|---|---|---|
| Logistic regression | 0.828 | 0.946 | 0.958 | 0.686 | 0.799 | 0.175 |
| **Random forest (champion v2)** | 0.844 | **0.951** | 0.966 | 0.676 | 0.795 | 0.150 |
| Gradient boosting | 0.845 | 0.950 | 0.965 | 0.679 | 0.797 | 0.156 |

The three models are close; the forest wins on the primary metric by a small margin. Precision among
the top 10 % scored customers is 0.998.

### Fraud detection (test window from 2026-12-22 17:16 UTC; 7,051 / 1,763 / 2,939 train / validation / test payments; 227 and 83 frauds in train and test)

Base rate: 2.8 % of labelled payments are fraud.

| Model | ROC-AUC | PR-AUC | Precision | Recall | F1 |
|---|---|---|---|---|---|
| Isolation forest (unsupervised baseline) | 0.861 | 0.356 | 0.257 | 0.530 | 0.347 |
| **Random forest (champion v2)**, threshold 0.355 | 0.989 | **0.870** | 0.750 | 0.868 | 0.805 |

At the chosen threshold the model catches 87 % of fraud while one in four flagged payments is
legitimate. The strongest signals are a country that differs from the customer's usual one, the
amount, an unusual device, and failed attempts on the order.

### A generator flaw found by the first training run

The first fraud model scored PR-AUC 1.000 on its holdout. Investigation showed the synthetic data,
not the model, was at fault: every fraud session came from a foreign country while legitimate
customers never left theirs, so one feature separated the classes perfectly (feature importance
0.32; 97.6 % of frauds vs 8.6 % of legitimate payments abroad). The generator now lets legitimate
customers travel (6 % of sessions) and switch devices (12 %), routes 30 % of fraud through a proxy in
the victim's country, and lets 40 % of fraudsters buy ordinary products. The platform was
regenerated from scratch and both models retrained.

This also exercised the promotion rule: re-scored on the new holdout, the old fraud champion (v1)
reached only PR-AUC 0.645, so v2 (0.870) was promoted automatically; for purchase propensity v2
beat v1 by 0.951 to 0.940.

## 5. Limitations

- Labels are synthetic: the generator decides who commits fraud, using rules a model can partly
  learn back (foreign country, new device, expensive items, failed attempts). Real fraud adapts to
  the model; these scores are much higher than real-world fraud detection achieves.
- Fraud labels cover completed payments only; blocked or abandoned fraud attempts are unlabelled.
- Customer history features are daily snapshots, so activity earlier on the same day as a payment
  is not yet in the profile (consistent between training and serving).
- The purchase model's label (any purchase in 7 days) is coarse; revenue-weighted targets would
  suit campaign planning better.
