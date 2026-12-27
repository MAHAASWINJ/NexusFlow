"""Online scoring with the champion models: Feast online features + the shared feature functions."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from nexusflow.api import db
from nexusflow.api.metrics import SCORING_LATENCY
from nexusflow.features.definitions import EDIT_PAGE_FEATURES, EDIT_USER_FEATURES, PROFILE_FEATURES, PURCHASE_FEATURES
from nexusflow.ml.features import EDIT_REQUEST, card_frame, edit_frame, fraud_frame, purchase_frame
from nexusflow.monitoring.registry import load_champion

_feast_lock = threading.Lock()


class TransactionIn(BaseModel):
    customer_id: str = Field(pattern=r"^C\d{6}$", examples=["C000042"])
    order_id: str | None = None
    amount_usd: float = Field(gt=0, le=1_000_000)
    payment_method: str | None = Field(default="card", examples=["card"])
    device_type: str | None = Field(default="desktop", examples=["mobile"])
    country: str | None = Field(default="US", examples=["DE"])
    event_hour: int = Field(default=12, ge=0, le=23)
    failed_attempts_this_order: int = Field(default=0, ge=0, le=20)
    session_views: int = Field(default=0, ge=0)
    session_cart_additions: int = Field(default=0, ge=0)
    session_seconds_to_payment: float = Field(default=0, ge=0)


class EditIn(BaseModel):
    """One wiki article edit. ``user_id`` and ``page_id`` are looked up in Feast; without them the author or
    page counts as not seen in the last 24 hours."""

    edit_id: str = Field(max_length=100, examples=["enwiki:1234567890"])
    user_id: str | None = Field(default=None, max_length=100)
    page_id: str | None = Field(default=None, max_length=400, examples=["enwiki:Apache Kafka"])
    user_kind: Literal["registered", "temporary", "ip", "bot", "hidden"] = "registered"
    is_minor: bool = False
    is_new_page: bool = False
    old_len: int = Field(default=0, ge=0)
    new_len: int = Field(ge=0)
    comment_len: int = Field(default=0, ge=0)
    is_section_edit: bool = False


class CardTransactionIn(BaseModel):
    """A transaction in the published format of the training data: amount and 28 anonymized components."""

    transaction_id: str = Field(max_length=100)
    amount: float = Field(ge=0, le=1_000_000)
    components: list[float] = Field(min_length=28, max_length=28, description="V1 to V28")


def online_rows(service: str, rows: list[dict[str, Any]]) -> dict[str, list[Any]]:
    import psycopg

    from nexusflow.features.store import get_store

    with _feast_lock:  # the Feast client is not documented as thread-safe
        for attempt in (1, 2):
            store = get_store()
            try:
                resp = store.get_online_features(features=store.get_feature_service(service), entity_rows=rows)
                return dict(resp.to_dict())
            except psycopg.OperationalError:
                # Feast's online store keeps one connection; after a PostgreSQL restart it is dead for good.
                # Rebuild the client once; a second failure means the database really is down.
                get_store.cache_clear()
                if attempt == 2:
                    raise
    raise AssertionError("unreachable")


def online_features(service: str, feature_names: list[str], customer_id: str) -> dict[str, Any]:
    resp = online_rows(service, [{"customer_id": customer_id}])
    return {f: (resp.get(f) or [None])[0] for f in feature_names}


def log_prediction(
    model_name: str,
    version: str,
    entity_id: str | None,
    score: float,
    decision: bool | None,
    features: dict[str, Any],
    latency_ms: float,
) -> None:
    db.execute(
        "INSERT INTO monitoring.predictions (model_name, model_version, entity_id, score, decision, features, "
        "latency_ms) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (model_name, version, entity_id, score, decision, json.dumps(features, default=str), latency_ms),
    )


def score_edits(edits: list[EditIn], event_times: list[datetime] | None = None, source: str = "api") -> list[dict]:
    """Scores a micro-batch: one Feast lookup and one model call. Each prediction's latency is the whole batch's."""
    t0 = time.perf_counter()
    model = load_champion("edit-revert-risk")
    rows = [{"user_id": e.user_id or "hidden", "page_id": e.page_id or ""} for e in edits]
    online = online_rows("edit_model_v1", rows)
    frame = pd.DataFrame([e.model_dump() for e in edits])[EDIT_REQUEST]
    for name in (*EDIT_USER_FEATURES, *EDIT_PAGE_FEATURES):
        frame[name] = online.get(name) or [None] * len(edits)
    X = edit_frame(frame)
    scores = model.model.predict_proba(X)[:, 1]
    latency = (time.perf_counter() - t0) * 1000
    SCORING_LATENCY.labels("edit-revert-risk").observe(latency / 1000)
    records = X.to_dict("records")
    times: list[Any] = [*event_times] if event_times else [None for _ in edits]
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO monitoring.predictions (model_name, model_version, entity_id, score, decision, features, "
            "latency_ms, source, event_ts, lookup) VALUES ('edit-revert-risk', %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (model.version, e.edit_id, float(s), bool(s >= model.threshold), json.dumps(f), latency, source, at,
                 json.dumps(r))
                for e, s, f, at, r in zip(edits, scores, records, times, rows, strict=True)
            ],
        )  # fmt: skip
    return [
        {
            "model": "edit-revert-risk",
            "model_version": model.version,
            "edit_id": e.edit_id,
            "probability_reverted": round(float(s), 4),
            "threshold": round(model.threshold, 4),
            "flagged": bool(s >= model.threshold),
            "author_known": bool(f["user_known"]),
            "page_known": bool(f["page_known"]),
            "latency_ms": round(latency, 1),
        }
        for e, s, f in zip(edits, scores, records, strict=True)
    ]


def score_card(tx: CardTransactionIn) -> dict[str, Any]:
    t0 = time.perf_counter()
    model = load_champion("card-fraud-detector")
    X = card_frame(pd.DataFrame([{"amount": tx.amount, **{f"v{i}": v for i, v in enumerate(tx.components, 1)}}]))
    score = float(model.model.predict_proba(X)[:, 1][0])
    latency = (time.perf_counter() - t0) * 1000
    SCORING_LATENCY.labels("card-fraud-detector").observe(latency / 1000)
    flagged = score >= model.threshold
    log_prediction(
        "card-fraud-detector", model.version, tx.transaction_id, score, flagged, X.iloc[0].to_dict(), latency
    )
    return {
        "model": "card-fraud-detector",
        "model_version": model.version,
        "transaction_id": tx.transaction_id,
        "probability_fraud": round(score, 6),
        "threshold": round(model.threshold, 6),
        "decision": "review" if flagged else "approve",
        "latency_ms": round(latency, 1),
    }


def fraud_reasons(row: pd.Series, profile: dict[str, Any]) -> list[str]:
    """Human-readable signals behind a score (descriptive, not a model explanation)."""
    reasons = []
    if not row["has_history"]:
        reasons.append("no purchase history for this customer")
    else:
        if not row["is_home_country"]:
            reasons.append(f"country differs from usual ({profile.get('home_country')})")
        if not row["is_usual_device"]:
            reasons.append(f"device differs from usual ({profile.get('usual_device')})")
        if not row["is_usual_payment_method"] and profile.get("usual_payment_method") not in (None, "none"):
            reasons.append(f"payment method differs from usual ({profile.get('usual_payment_method')})")
        if row["amount_to_avg_purchase"] >= 3:
            reasons.append(f"amount is {row['amount_to_avg_purchase']:.1f}x the customer's average")
    if row["failed_attempts_this_order"] >= 2:
        reasons.append(f"{int(row['failed_attempts_this_order'])} failed payment attempts on this order")
    return reasons


def score_transaction(tx: TransactionIn, source: str = "api") -> dict[str, Any]:
    t0 = time.perf_counter()
    model = load_champion("fraud-detector")
    profile = online_features("fraud_model_v1", list(PROFILE_FEATURES), tx.customer_id)
    X = fraud_frame(pd.DataFrame([{**tx.model_dump(), **profile}]))
    score = float(model.model.predict_proba(X)[:, 1][0])
    flagged = score >= model.threshold
    latency = (time.perf_counter() - t0) * 1000
    SCORING_LATENCY.labels("fraud-detector").observe(latency / 1000)
    features = X.iloc[0].to_dict()
    log_prediction("fraud-detector", model.version, tx.order_id, score, flagged, features, latency)
    return {
        "model": "fraud-detector",
        "model_version": model.version,
        "score": round(score, 4),
        "threshold": round(model.threshold, 4),
        "decision": "review" if flagged else "approve",
        "reasons": fraud_reasons(X.iloc[0], profile),
        "profile_found": profile.get("events_to_date") is not None,
        "features": features,
        "latency_ms": round(latency, 1),
        "source": source,
    }


def score_customer(customer_id: str) -> dict[str, Any]:
    t0 = time.perf_counter()
    model = load_champion("purchase-propensity")
    feats = online_features("purchase_model_v1", PURCHASE_FEATURES, customer_id)
    X = purchase_frame(pd.DataFrame([feats]))
    score = float(model.model.predict_proba(X)[:, 1][0])
    latency = (time.perf_counter() - t0) * 1000
    SCORING_LATENCY.labels("purchase-propensity").observe(latency / 1000)
    log_prediction(
        "purchase-propensity", model.version, customer_id, score, score >= model.threshold, X.iloc[0].to_dict(), latency
    )
    return {
        "model": "purchase-propensity",
        "model_version": model.version,
        "customer_id": customer_id,
        "probability_purchase_7d": round(score, 4),
        "threshold": round(model.threshold, 4),
        "segment": "high" if score >= 0.7 else "medium" if score >= 0.4 else "low",
        "features_found": any(v is not None for v in feats.values()),
        "features": X.iloc[0].to_dict(),
        "latency_ms": round(latency, 1),
    }


def score_latest_snapshot(limit: int = 50) -> list[dict[str, Any]]:
    """Batch-score every customer in the newest feature snapshot (offline table), highest first."""
    model = load_champion("purchase-propensity")
    df = pd.DataFrame(
        db.rows(
            "SELECT * FROM features.feat_customer_daily WHERE snapshot_date = "
            "(SELECT max(snapshot_date) FROM features.feat_customer_daily)"
        )
    )
    if df.empty:
        return []
    df["score"] = model.model.predict_proba(purchase_frame(df))[:, 1]
    top = df.sort_values("score", ascending=False).head(limit)
    return [
        {
            "customer_id": r.customer_id,
            "probability_purchase_7d": round(float(r.score), 4),
            "views_7d": int(r.views_7d),
            "cart_additions_7d": int(r.cart_additions_7d),
            "purchases_30d": int(r.purchases_30d),
            "days_since_last_purchase": int(r.days_since_last_purchase),
            "snapshot_date": str(r.snapshot_date),
        }
        for r in top.itertuples()
    ]
