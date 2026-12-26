# ADR 0009: Gated promotion, selection on validation, no class weighting

- Status: Accepted (U5).

## Decision

- Training settings live in `configs/ml/*.toml`. Every run logs the file's hash and a content hash of
  its dataset.
- A challenger replaces the champion only if it passes every gate on the test window:
  - a metric floor;
  - a maximum Brier score;
  - a maximum expected calibration error;
  - beating the champion, which is re-scored on the same window.
- Every champion change is recorded, and rollback walks that history (CLI, API and dashboard).
- Fraud candidates are chosen on the validation slice. The test window is used once, for reporting and
  gating.
- No `class_weight="balanced"`. It miscalibrated both models (purchase ECE 0.18 weighted vs 0.04
  unweighted), and the decision threshold is tuned separately anyway.

## Consequences

- A model that is better on average can still be refused for poor calibration. This happened to
  purchase challenger v4.
- Calibration is measured and gated, not corrected. A Platt or isotonic step could be added later.
