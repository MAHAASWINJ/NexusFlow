# Monitoring

Three separate questions, answered separately (`nexusflow/monitoring/drift.py`, every 30 minutes via
the `monitoring` Prefect flow, or on demand from the dashboard's Drift page):

| Question | Method | Needs labels? |
|---|---|---|
| Have the model's **inputs** changed? (data drift) | PSI per feature against the champion's training reference (`reference.json`, quantile bins); two-sample KS test for numeric features | no |
| Have the model's **outputs** changed? (prediction drift) | PSI of the score distribution against training scores | no |
| Is the model still **right**? (performance) | precision / recall / PR-AUC of logged fraud decisions joined with labels that arrived later | yes (30 min – 6 h delay) |
| Do live edit predictions match what happened? | the same, for `edit-revert-risk` against Wikimedia's revert tag; only edits older than 72 h, at least 500 of them with 20 reverts | yes (days) |

Thresholds come from `.env`: PSI ≥ 0.10 is a warning, ≥ 0.25 an alert; alerts land in
`monitoring.alerts` and on the dashboard. Current inputs are the last 24 hours of logged
predictions (at least 200); otherwise the newest complete day of the feature table, scored by the
champion.

Cumulative "to date" features (tenure, events / purchases / countries to date, days since last
purchase) grow with the age of the data by construction, so their PSI is reported as information
and never graded into an alert.

## First alert on live edits: a cold start (27 December 2026)

Forty minutes after `edit-revert-risk` went into service the data-drift check raised an alert. The largest shift per
20-minute slot of live predictions:

| Slot (UTC) | Predictions | Largest feature PSI | Grade |
|---|---|---|---|
| 09:20 | 236 | 5.21 | alert |
| 09:40 | 1,196 | 1.17 | alert |
| 10:00 | 1,209 | 0.99 | alert |
| 10:20 | 254 | 0.23 | warning |

The features at the top count what an author did in the last 24 hours, and the feature store was still being filled
with that day. Predictions made in the first hour after a new start therefore understate activity. The check reads the last 24
hours of predictions, so the alert clears about a day later, not at once.

## Examples from generated data (version 2)

## Verification: an injected shift (2026-12-26)

250 fraud-scoring requests were sent through the API with amounts inflated about 5× (a simulated
currency bug), then the drift check ran on the logged predictions:

| | Before | After |
|---|---|---|
| `amount_usd` PSI | 0.006 (ok) | **5.60 (alert)** |
| `amount_usd` mean (training reference $135) | $125 | $588 |
| Prediction drift PSI (fraud model) | 0.033 (ok) | **0.456 (alert)** |
| Alerts raised | — | data drift and prediction drift on fraud-detector v2 |

`tests/unit/test_drift.py` checks the same logic deterministically: unchanged data stays quiet, a
3× amount shift and a changed country mix alert, untouched features stay quiet.

## A true positive found on day one

The first drift run flagged the purchase model's 7- and 30-day activity features. The
cause is genuine: the history is a 14-day simulation, so the training snapshots (its first week)
had not yet accumulated full 30-day windows, while today's snapshots have. The training data was
unrepresentative of the steady state; the daily retraining flow fixes this as the history grows.
This is exactly what data-drift monitoring is for, so the alert was left in place rather than tuned
away.

## Data quality

See `docs/warehouse-and-orchestration.md` §4. Data-quality checks run in the warehouse pipeline (as a
gate) and every 30 minutes in the monitoring flow.

## A second true positive: training data generated differently from live traffic

With live traffic flowing, the fraud model's `session_seconds_to_payment` drifted hard (training mean
about 6,900 s, live about 390 s). The training history was a backfill generated at 0.3 events per
second spread over 200 concurrent sessions, which stretches every simulated session to hours; the
live generator ran at 2 events per second. The monitor caught a genuine difference between the
process that produced the training data and the one producing live traffic, which is what it is for.
Retraining on data produced at the live rate (or making session length independent of the global
event rate in the generator) would remove it.
