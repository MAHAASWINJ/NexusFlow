"""Data drift, prediction drift and model-performance monitoring.

* Data drift: PSI per feature between the champion model's training reference (``reference.json``
  logged with the model) and recent serving inputs; a two-sample KS test for numeric features.
* Prediction drift: PSI between the training score distribution and recent prediction scores.
* Performance: precision / recall / PR-AUC of recent fraud predictions whose labels have arrived.

Results are stored in ``monitoring.drift_reports``; a PSI above ``DRIFT_PSI_ALERT`` raises an alert.
Recent inputs come from ``monitoring.predictions`` (logged by the API) and, when too few predictions
exist, from the newest rows of the dbt feature tables (what the model would see).
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from typing import Any

import numpy as np
import pandas as pd
import psycopg
from psycopg.rows import tuple_row
from scipy.stats import ks_2samp

from nexusflow.config import Settings, get_settings

log = logging.getLogger("nexusflow.monitoring.drift")
EPS = 1e-4
REAL_MODELS = ("edit-revert-risk", "purchase-propensity", "card-fraud-detector")
SYNTHETIC_MODEL = "fraud-detector"  # trained on generated payments; exists for tests of the synthetic mode only
REVERT_MATURITY_HOURS = 48  # as dbt's edit_label_maturity_hours: an edit not reverted by then counts as kept
# Cumulative "to date" features grow with the age of the data by construction (every account gets older),
# so their drift is reported for information but never graded into warnings or alerts.
CUMULATIVE_FEATURES = {
    "tenure_days",
    "events_to_date",
    "purchases_to_date",
    "countries_to_date",
    "days_since_last_purchase",
}

DDL = """
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.predictions (
    id BIGSERIAL PRIMARY KEY, model_name TEXT NOT NULL, model_version TEXT NOT NULL, entity_id TEXT,
    score DOUBLE PRECISION NOT NULL, decision BOOLEAN, features JSONB NOT NULL, latency_ms DOUBLE PRECISION,
    predicted_at TIMESTAMPTZ NOT NULL DEFAULT now());
ALTER TABLE monitoring.predictions ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'api';
ALTER TABLE monitoring.predictions ADD COLUMN IF NOT EXISTS event_ts TIMESTAMPTZ;
ALTER TABLE monitoring.predictions ADD COLUMN IF NOT EXISTS lookup JSONB;
CREATE INDEX IF NOT EXISTS predictions_entity ON monitoring.predictions (entity_id);
CREATE INDEX IF NOT EXISTS predictions_model_time ON monitoring.predictions (model_name, predicted_at);
CREATE TABLE IF NOT EXISTS monitoring.drift_reports (
    id BIGSERIAL PRIMARY KEY, model_name TEXT NOT NULL, model_version TEXT NOT NULL, kind TEXT NOT NULL,
    status TEXT NOT NULL, summary JSONB NOT NULL, details JSONB NOT NULL, sample_source TEXT,
    sample_rows INT, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS drift_reports_time ON monitoring.drift_reports (model_name, created_at);
"""


def models(s: Settings) -> tuple[str, ...]:
    """The models this installation serves: the one trained on generated data only in synthetic mode."""
    return (*REAL_MODELS, SYNTHETIC_MODEL) if s.data_mode == "synthetic" else REAL_MODELS


def psi_numeric(edges: list[float], ref_props: list[float], values: np.ndarray) -> float:
    """PSI of ``values`` against reference proportions over the reference's quantile bins."""
    if len(edges) < 2 or len(values) == 0:
        return 0.0
    inner = np.asarray(edges[1:-1])
    idx = np.searchsorted(inner, values, side="right")  # values outside the range fall in the end bins
    cur = np.bincount(idx, minlength=len(ref_props))[: len(ref_props)] / len(values)
    ref = np.asarray(ref_props)
    cur, ref = np.clip(cur, EPS, None), np.clip(ref, EPS, None)
    return float(np.sum((cur - ref) * np.log(cur / ref)))


def psi_categorical(ref_props: dict[str, float], values: pd.Series) -> float:
    cur = values.astype(str).value_counts(normalize=True).to_dict()
    keys = set(ref_props) | set(cur)
    return float(
        sum(
            (max(cur.get(k, 0), EPS) - max(ref_props.get(k, 0), EPS))
            * np.log(max(cur.get(k, 0), EPS) / max(ref_props.get(k, 0), EPS))
            for k in keys
        )
    )


@dataclass
class FeatureDrift:
    feature: str
    psi: float
    status: str
    ks_statistic: float | None = None
    ks_pvalue: float | None = None
    reference_mean: float | None = None
    current_mean: float | None = None


@dataclass
class DriftReport:
    model_name: str
    model_version: str
    kind: str  # data | prediction | performance
    status: str
    sample_source: str
    sample_rows: int
    summary: dict[str, Any]
    details: list[dict] = field(default_factory=list)


def grade(psi: float, s: Settings) -> str:
    return "alert" if psi >= s.drift_psi_alert else "warn" if psi >= s.drift_psi_warn else "ok"


def data_drift(reference: dict, current: pd.DataFrame, s: Settings) -> list[FeatureDrift]:
    out = _data_drift(reference, current, s)
    for f in out:
        if f.feature in CUMULATIVE_FEATURES:
            f.status = "info"
    return out


def _data_drift(reference: dict, current: pd.DataFrame, s: Settings) -> list[FeatureDrift]:
    out = []
    for name, ref in reference["features"].items():
        if name not in current.columns:
            continue
        col = current[name]
        if ref["type"] == "numeric":
            values = pd.to_numeric(col, errors="coerce").dropna().to_numpy(float)
            psi = psi_numeric(ref["edges"], ref["proportions"], values)
            ks = ks_2samp(ref["sample"], values) if len(values) and ref.get("sample") else None
            out.append(
                FeatureDrift(
                    name,
                    round(psi, 4),
                    grade(psi, s),
                    round(float(ks.statistic), 4) if ks else None,
                    round(float(ks.pvalue), 6) if ks else None,
                    ref.get("mean"),
                    float(values.mean()) if len(values) else None,
                )
            )
        else:
            psi = psi_categorical(ref["proportions"], col)
            out.append(FeatureDrift(name, round(psi, 4), grade(psi, s)))
    return sorted(out, key=lambda f: -f.psi)


def prediction_drift(reference: dict, scores: np.ndarray, s: Settings) -> tuple[float, str]:
    p = reference["prediction"]
    psi = psi_numeric(p["edges"], p["proportions"], scores)
    return round(psi, 4), grade(psi, s)


def overall(statuses: list[str]) -> str:
    return "alert" if "alert" in statuses else "warn" if "warn" in statuses else "ok"


def save(conn: psycopg.Connection, report: DriftReport) -> None:
    conn.execute(
        "INSERT INTO monitoring.drift_reports (model_name, model_version, kind, status, summary, details, "
        "sample_source, sample_rows) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (
            report.model_name,
            report.model_version,
            report.kind,
            report.status,
            json.dumps(report.summary),
            json.dumps(report.details, default=str),
            report.sample_source,
            report.sample_rows,
        ),
    )
    if report.status == "alert":
        conn.execute(
            "INSERT INTO monitoring.alerts (source, severity, title, details) VALUES (%s, %s, %s, %s)",
            (
                "drift",
                "warning",
                f"{report.kind.capitalize()} drift on {report.model_name} v{report.model_version}",
                json.dumps(report.summary),
            ),
        )


def ensure_schema(conn: psycopg.Connection) -> None:
    from nexusflow.quality import DDL as QUALITY_DDL
    from nexusflow.warehouse.roles import run_ddl

    run_ddl(conn, QUALITY_DDL + DDL)  # the first has monitoring.alerts


def current_inputs(
    conn: psycopg.Connection, model_name: str, feature_cols: list[str], min_rows: int = 200, hours: int = 24
) -> tuple[pd.DataFrame, np.ndarray, str]:
    """Recent serving inputs and scores; falls back to the newest feature-table rows."""
    rows = conn.execute(
        "SELECT features, score FROM monitoring.predictions WHERE model_name = %s "
        "AND predicted_at > now() - make_interval(hours => %s)",
        (model_name, hours),
    ).fetchall()
    if len(rows) >= min_rows:
        return pd.DataFrame([r[0] for r in rows]), np.array([r[1] for r in rows], float), "predictions"
    return pd.DataFrame(columns=feature_cols), np.array([]), "none"


def run_for_model(
    conn: psycopg.Connection,
    model_name: str,
    s: Settings,
    fallback: pd.DataFrame | None = None,
    fallback_scores: np.ndarray | None = None,
) -> list[DriftReport]:
    from nexusflow.monitoring.registry import champion_reference

    version, reference = champion_reference(model_name)
    cols = list(reference["features"])
    frame, scores, source = current_inputs(conn, model_name, cols)
    if source == "none" and fallback is not None:
        frame, scores, source = (
            fallback,
            fallback_scores if fallback_scores is not None else np.array([]),
            "feature_table",
        )
    reports: list[DriftReport] = []
    if len(frame):
        feats = data_drift(reference, frame, s)
        status = overall([f.status for f in feats])
        drifted = [f.feature for f in feats if f.status in ("warn", "alert")]
        reports.append(
            DriftReport(
                model_name,
                version,
                "data",
                status,
                source,
                len(frame),
                {
                    "max_psi": max((f.psi for f in feats), default=0),
                    "drifted_features": drifted,
                    "features_checked": len(feats),
                },
                [asdict(f) for f in feats],
            )
        )
    if len(scores):
        psi, status = prediction_drift(reference, scores, s)
        reports.append(
            DriftReport(
                model_name,
                version,
                "prediction",
                status,
                source,
                len(scores),
                {"psi": psi, "reference_mean": reference["prediction"]["mean"], "current_mean": float(np.mean(scores))},
            )
        )
    for r in reports:
        save(conn, r)
    return reports


def fraud_performance(conn: psycopg.Connection, s: Settings, days: int = 7) -> DriftReport | None:
    """Precision / recall of logged fraud decisions whose delayed labels have arrived."""
    rows = conn.execute(
        "SELECT p.score, p.decision, l.is_fraud, p.model_version FROM monitoring.predictions p "
        "JOIN raw.fraud_labels l ON l.order_id = p.entity_id "
        "WHERE p.model_name = 'fraud-detector' AND p.predicted_at > now() - make_interval(days => %s)",
        (days,),
    ).fetchall()
    if len(rows) < 30:
        return None
    from nexusflow.ml.common import classification_metrics

    y = np.array([int(r[2]) for r in rows])
    score = np.array([r[0] for r in rows])
    decision = np.array([bool(r[1]) for r in rows])
    m = classification_metrics(y, score, 0.5)
    tp = int(np.sum(decision & (y == 1)))
    precision = tp / max(int(decision.sum()), 1)
    recall = tp / max(int(y.sum()), 1)
    status = "alert" if y.sum() and recall < 0.3 else "ok"
    report = DriftReport(
        "fraud-detector",
        str(rows[-1][3]),
        "performance",
        status,
        "labelled_predictions",
        len(rows),
        {
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "pr_auc": round(m["pr_auc"], 4),
            "labelled": len(rows),
            "frauds": int(y.sum()),
        },
    )
    save(conn, report)
    return report


def revert_outcomes(conn: psycopg.Connection, days: int = 14) -> dict[str, Any]:
    """Live edit predictions against what then happened. Precision and recall are reported only over predictions
    whose outcome is final; earlier numbers would count edits that may still be reverted as kept."""
    counts = (
        conn.cursor(row_factory=tuple_row)
        .execute(
            "SELECT count(*), count(*) FILTER (WHERE o.outcome), "
            "count(*) FILTER (WHERE p.decision AND o.outcome), count(*) FILTER (WHERE p.decision), "
            "count(*) FILTER (WHERE p.event_ts < now() - make_interval(hours => %s)) "
            "FROM monitoring.predictions p LEFT JOIN raw.outcomes o ON o.entity_id = p.entity_id "
            "AND o.label_type = 'revert' WHERE p.model_name = 'edit-revert-risk' AND p.source = 'live' "
            "AND p.predicted_at > now() - make_interval(days => %s)",
            (REVERT_MATURITY_HOURS, days),
        )
        .fetchone()
    )
    assert counts is not None
    return {
        "predictions": counts[0], "confirmed_reverted": counts[1], "confirmed_and_flagged": counts[2],
        "flagged": counts[3], "matured": counts[4], "awaiting_outcome": counts[0] - counts[4],
        "maturity_hours": REVERT_MATURITY_HOURS,
    }  # fmt: skip


def revert_performance(conn: psycopg.Connection, s: Settings, days: int = 14) -> DriftReport | None:
    rows = conn.execute(
        "SELECT p.score, p.decision, coalesce(o.outcome, false), p.model_version FROM monitoring.predictions p "
        "LEFT JOIN raw.outcomes o ON o.entity_id = p.entity_id AND o.label_type = 'revert' "
        "WHERE p.model_name = 'edit-revert-risk' AND p.source = 'live' "
        "AND p.event_ts < now() - make_interval(hours => %s) AND p.predicted_at > now() - make_interval(days => %s) "
        "AND p.model_version = (SELECT model_version FROM monitoring.predictions "
        "WHERE model_name = 'edit-revert-risk' ORDER BY id DESC LIMIT 1)",
        (REVERT_MATURITY_HOURS, days),
    ).fetchall()
    y = np.array([int(r[2]) for r in rows])
    if len(rows) < 500 or not 20 <= y.sum() < len(y):
        return None  # too few final outcomes to judge
    from nexusflow.ml.common import classification_metrics

    decision = np.array([float(r[1]) for r in rows])
    m = classification_metrics(y, np.array([r[0] for r in rows]), 0.5)
    d = classification_metrics(y, decision, 0.5)
    lift = m["pr_auc"] / float(y.mean())
    report = DriftReport(
        "edit-revert-risk", str(rows[-1][3]), "performance", "alert" if lift < 1.5 else "ok",
        "matured_live_predictions",
        len(rows),
        {"labelled": len(rows), "reverted": int(y.sum()), "pr_auc": round(m["pr_auc"], 4), "lift": round(lift, 2),
         "roc_auc": round(m["roc_auc"], 4), "brier": round(m["brier"], 4), "precision": round(d["precision"], 4),
         "recall": round(d["recall"], 4), "false_positive_rate": round(d["false_positive_rate"], 4)},
    )  # fmt: skip
    save(conn, report)
    return report


def run(settings: Settings | None = None) -> list[DriftReport]:
    s = settings or get_settings()
    from nexusflow.monitoring.registry import feature_table_sample

    reports: list[DriftReport] = []
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        ensure_schema(conn)
        for model in models(s):
            try:
                frame, scores = feature_table_sample(model)
                reports += run_for_model(conn, model, s, frame, scores)
            except LookupError as exc:  # no champion registered yet
                log.info("skipping %s: %s", model, exc)
        reports += [r for r in (fraud_performance(conn, s), revert_performance(conn, s)) if r]
    for r in reports:
        log.info("%s %s drift: %s %s", r.model_name, r.kind, r.status, r.summary)
    return reports


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run()
