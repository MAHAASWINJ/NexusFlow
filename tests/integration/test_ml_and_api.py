"""Feature store, trained models and the API, against the running platform (skips what is not there yet)."""

from __future__ import annotations

import socket

import pytest

from nexusflow.config import get_settings

pytestmark = pytest.mark.integration


def _api_up() -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", get_settings().api_port)) == 0


def _champion(name: str) -> bool:
    try:
        from nexusflow.monitoring.registry import champion_version

        champion_version(name)
        return True
    except Exception:
        return False


needs_api = pytest.mark.skipif(not _api_up(), reason="API not running (python -m nexusflow.stack up app)")
needs_models = pytest.mark.skipif(
    not (_champion("fraud-detector") and _champion("purchase-propensity")), reason="models not trained yet"
)


def test_historical_features_are_point_in_time():
    """Feast must return the snapshot valid at the requested time, never a later one."""
    import pandas as pd
    import psycopg

    from nexusflow.features.store import get_store

    s = get_settings()
    try:
        conn = psycopg.connect(s.warehouse_dsn, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    with conn:
        if conn.execute("SELECT to_regclass('features.feat_customer_daily')").fetchone()[0] is None:
            pytest.skip("feature tables not built yet (dbt build)")
        rows = conn.execute(
            "SELECT customer_id, snapshot_date, feature_ts, views_7d FROM features.feat_customer_daily "
            "WHERE customer_id = (SELECT customer_id FROM features.feat_customer_daily "
            "GROUP BY customer_id ORDER BY count(*) DESC LIMIT 1) ORDER BY snapshot_date"
        ).fetchall()
    if len(rows) < 3:
        pytest.skip("not enough feature history")
    customer, mid = rows[0][0], rows[len(rows) // 2]
    # Ask for features half a day after the middle snapshot became valid: Feast must return that snapshot.
    when = mid[2] + pd.Timedelta(hours=12)
    store = get_store()
    got = store.get_historical_features(
        entity_df=pd.DataFrame({"customer_id": [customer], "event_timestamp": [when]}),
        features=["customer_activity:views_7d"],
    ).to_df()
    assert int(got["views_7d"].iloc[0]) == int(mid[3])


@needs_api
def test_health_and_analytics_endpoints():
    from nexusflow.api.client import api_client

    client = api_client()
    assert client.get("/health", timeout=10).json()["checks"]["postgres"] == "ok"
    for path in (
        "/api/v1/analytics/overview",
        "/api/v1/analytics/revenue?days=7",
        "/api/v1/analytics/funnel",
        "/api/v1/monitoring/data-quality",
        "/api/v1/monitoring/streaming",
        "/api/v1/realtime",
    ):
        r = client.get(path, timeout=30)
        assert r.status_code == 200, (path, r.text[:200])


@needs_api
@needs_models
def test_fraud_scoring_flags_an_account_takeover_pattern():
    from nexusflow.api.client import api_client

    client = api_client()
    # A long-standing customer's profile, then a payment that breaks every habit of that profile.
    profile = client.get("/api/v1/analytics/customers?limit=1", timeout=30).json()[0]
    usual = {
        "customer_id": profile["customer_id"],
        "amount_usd": 60.0,
        "country": profile["home_country"],
        "device_type": profile["usual_device"],
        "payment_method": "card",
        "event_hour": 14,
        "failed_attempts_this_order": 0,
        "session_views": 6,
        "session_cart_additions": 2,
        "session_seconds_to_payment": 600,
    }
    foreign = "IN" if profile["home_country"] != "IN" else "US"
    takeover = {
        **usual,
        "amount_usd": 2500.0,
        "country": foreign,
        "failed_attempts_this_order": 3,
        "payment_method": "bank_transfer",
        "session_views": 1,
        "session_seconds_to_payment": 45,
    }
    a = client.post("/api/v1/predict/fraud", json=usual, timeout=30).json()
    b = client.post("/api/v1/predict/fraud", json=takeover, timeout=30).json()
    assert b["score"] > a["score"]
    assert b["decision"] == "review" and any("country" in r for r in b["reasons"])
    assert client.post("/api/v1/predict/fraud", json={**usual, "amount_usd": -5}, timeout=10).status_code == 422


@needs_api
@needs_models
def test_purchase_scoring_and_registry():
    from nexusflow.api.client import api_client

    client = api_client()
    top = client.get("/api/v1/predict/purchase?limit=5", timeout=60).json()
    assert top and 0 <= top[0]["probability_purchase_7d"] <= 1
    one = client.get(f"/api/v1/predict/purchase/{top[0]['customer_id']}", timeout=30).json()
    assert 0 <= one["probability_purchase_7d"] <= 1
    models = {m["name"]: m for m in client.get("/api/v1/models", timeout=30).json()}
    assert {"fraud-detector", "purchase-propensity"} <= set(models)
    assert all("champion" in m["aliases"] for m in models.values())
