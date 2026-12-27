"""Training-serving consistency and model rollback, against the running platform (skips what is not there yet)."""

from __future__ import annotations

import socket

import httpx
import pandas as pd
import pytest

from nexusflow.config import get_settings

pytestmark = pytest.mark.integration


def _up(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _warehouse():
    import psycopg

    try:
        conn = psycopg.connect(get_settings().warehouse_dsn, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    with conn:
        if conn.execute("SELECT to_regclass('features.feat_customer_profile')").fetchone()[0] is None:
            pytest.skip("feature tables not built yet (dbt build)")


def test_online_features_match_offline_point_in_time_features():
    """What the API scores with (online store, serving code path) equals what training would see at that time."""
    from nexusflow.api.scoring import online_features
    from nexusflow.features.definitions import PROFILE_FEATURES, PURCHASE_FEATURES
    from nexusflow.features.store import get_store, materialize
    from nexusflow.ml.common import query_df, utc
    from nexusflow.ml.features import fraud_frame, purchase_frame

    _warehouse()
    end = materialize()
    customers = query_df(
        "SELECT DISTINCT customer_id FROM features.feat_customer_profile "
        "WHERE feature_ts <= %s AND feature_ts > %s - interval '2 days' ORDER BY customer_id LIMIT 12",
        (end, end),
    )["customer_id"].tolist()
    if len(customers) < 5:
        pytest.skip("no feature snapshot inside the 2-day TTL")
    store = get_store()
    entity_df = pd.DataFrame({"customer_id": customers, "event_timestamp": pd.Timestamp(end)})
    request = {"amount_usd": 180.0, "payment_method": "card", "device_type": "mobile", "country": "DE", "event_hour": 3}

    for service, names, frame in (
        ("fraud_model_v1", list(PROFILE_FEATURES), lambda d: fraud_frame(d.assign(**request))),
        ("purchase_model_v1", list(PURCHASE_FEATURES), purchase_frame),
    ):
        offline = store.get_historical_features(
            entity_df=entity_df, features=store.get_feature_service(service)
        ).to_df()
        offline["event_timestamp"] = utc(offline["event_timestamp"])
        offline = offline.set_index("customer_id").loc[customers, names].reset_index(drop=True)
        online = pd.DataFrame([online_features(service, names, c) for c in customers])[names]
        # Real sources leave fields empty (the retail data names no device), but every customer must be found.
        assert offline.notna().any(axis=1).all(), f"{service}: offline store has gaps"
        for col in names:
            a, b = offline[col], online[col]
            if pd.api.types.is_numeric_dtype(a):
                pd.testing.assert_series_equal(a.astype(float), b.astype(float), check_names=False, rtol=1e-9)
            else:
                assert a.astype(str).tolist() == b.astype(str).tolist(), f"{service}.{col}"
        # and the model inputs built from either side are identical
        pd.testing.assert_frame_equal(frame(offline), frame(online), check_dtype=False)


needs_api = pytest.mark.skipif(not _up(get_settings().api_port), reason="API not running")


@needs_api
def test_rollback_through_the_api_moves_the_served_champion_and_back():
    from nexusflow.api.security import issue_token
    from nexusflow.monitoring.registry import load_champion

    s = get_settings()
    base = f"http://127.0.0.1:{s.api_port}/api/v1/models/fraud-detector"

    def client(role: str) -> httpx.Client:
        return httpx.Client(timeout=120, headers={"Authorization": f"Bearer {issue_token(f'it-{role}', role, 10)}"})

    admin, service = client("admin"), client("service")
    hist = admin.get(f"{base}/history")
    if hist.status_code == 404:
        pytest.skip("fraud-detector not trained yet")
    before = hist.json()["champion"]
    if len({h["version"] for h in hist.json()["history"]} - {before}) == 0:
        pytest.skip("no earlier champion to roll back to")

    assert service.post(f"{base}/rollback", json={}).status_code == 403  # automation never has admin rights
    r = admin.post(f"{base}/rollback", json={})
    try:
        assert r.status_code == 200, r.text
        rolled = r.json()["champion"]
        assert rolled != before
        assert admin.get(f"{base}/history").json()["champion"] == rolled
        assert load_champion("fraud-detector", max_age_s=0).version == rolled  # the serving code path follows
        assert admin.post(f"{base}/rollback", json={"version": rolled}).status_code == 409
        assert admin.post(f"{base}/rollback", json={"version": "999999"}).status_code == 404
    finally:
        assert admin.post(f"{base}/promote", json={"version": before}).status_code == 200
    assert admin.get(f"{base}/history").json()["champion"] == before
    assert load_champion("fraud-detector", max_age_s=0).version == before


def test_live_edit_features_match_offline_point_in_time_features():
    """The same for the model that scores live edits: its lookup against Feast's point-in-time join."""
    from nexusflow.api.scoring import online_rows
    from nexusflow.features.store import get_store, materialize
    from nexusflow.ml.common import query_df
    from nexusflow.ml.features import EDIT_PAGE_FEATURES, EDIT_USER_FEATURES

    _warehouse()
    end = materialize()
    rows = query_df(
        "SELECT user_id, page_id FROM (SELECT DISTINCT ON (user_id) user_id, page_id, edited_at "
        "FROM features.feat_edits WHERE user_id IS NOT NULL AND page_id IS NOT NULL "
        "AND edited_at > %s - interval '20 hours' ORDER BY user_id, edited_at DESC) e ORDER BY user_id LIMIT 200",
        (end,),
    )
    if len(rows) < 20:
        pytest.skip("no recent edits in the warehouse")
    names = [*EDIT_USER_FEATURES, *EDIT_PAGE_FEATURES]
    rows["event_timestamp"], rows["n"] = pd.Timestamp(end), range(len(rows))
    store = get_store()
    offline = (
        store.get_historical_features(entity_df=rows, features=store.get_feature_service("edit_model_v1"))
        .to_df()
        .sort_values("n")[names]
        .astype(float)
        .reset_index(drop=True)
    )
    online = pd.DataFrame(online_rows("edit_model_v1", rows[["user_id", "page_id"]].to_dict("records")))[names]
    assert offline["user_edits_24h"].notna().sum() >= 20  # the comparison is not between two empty sides
    pd.testing.assert_frame_equal(offline, online.astype(float), rtol=1e-9)
