"""Endpoints behind the dashboard's drill-downs, history charts, timeline and model comparison.

In-process (FastAPI TestClient) against the real PostgreSQL; where the warehouse, Prometheus or the model
registry is not there yet (as in CI), the endpoint must say so with 503/404 rather than fail.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from nexusflow.api.security import service_token

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def client():
    from nexusflow.api.main import app

    with TestClient(app) as c:
        c.headers["Authorization"] = f"Bearer {service_token(10)}"
        yield c


def test_revenue_date_range_and_order_drill_down(client):
    r = client.get("/api/v1/analytics/revenue", params={"start": "2026-12-20", "end": "2026-12-22"})
    if r.status_code == 503:
        pytest.skip("warehouse marts not built")
    days = [row["date_day"] for row in r.json()]
    assert all("2026-12-20" <= d <= "2026-12-22" for d in days)
    if not days:
        pytest.skip("no data in that range")
    day = days[-1]
    drill = client.get("/api/v1/analytics/orders", params={"day": day, "limit": 5}).json()
    assert drill["summary"]["orders"] >= len(drill["orders"])
    assert all(o["created_ts"].startswith(day) for o in drill["orders"])
    fraud = client.get("/api/v1/analytics/orders", params={"day": day, "fraud_only": True}).json()
    assert all(o["is_fraud"] for o in fraud["orders"]) and fraud["summary"]["orders"] == fraud["summary"]["fraud"]


def test_order_drill_down_validates_its_input(client):
    assert client.get("/api/v1/analytics/orders", params={"day": "yesterday"}).status_code == 422
    assert client.get("/api/v1/analytics/orders", params={"day": "2026-12-22", "status": "x;drop"}).status_code == 422


def test_timeline_is_sorted_and_inside_the_window(client):
    from datetime import UTC, datetime, timedelta

    r = client.get("/api/v1/monitoring/timeline", params={"hours": 6})
    assert r.status_code == 200
    events = r.json()["events"]
    stamps = [datetime.fromisoformat(e["at"]) for e in events]
    assert stamps == sorted(stamps, reverse=True)
    assert all(t >= datetime.now(UTC) - timedelta(hours=6, minutes=1) for t in stamps)
    assert all(e["kind"] in ("alert", "failure", "recovery") for e in events)


def test_kafka_history_comes_from_prometheus_or_says_it_cannot(client):
    r = client.get("/api/v1/monitoring/kafka/history", params={"minutes": 30})
    assert r.status_code in (200, 503)
    if r.status_code == 200:
        d = r.json()
        assert {"throughput", "lag", "topics", "queries"} <= set(d)
        assert all("t" in p for p in d["throughput"])
    else:
        assert "Prometheus" in r.json()["detail"]


def test_model_comparison(client):
    from nexusflow.ml.lifecycle import champion

    try:
        current = champion("fraud-detector")
    except Exception:
        current = None
    if current is None or current == "1":
        pytest.skip("needs at least two registered fraud-detector versions")
    r = client.get("/api/v1/models/fraud-detector/compare", params={"a": current, "b": "1"})
    assert r.status_code == 200
    a, b = r.json()["versions"]
    assert a["version"] == current and b["version"] == "1"
    assert "test_pr_auc" in a["metrics"]
    assert client.get("/api/v1/models/fraud-detector/compare", params={"a": current, "b": "999999"}).status_code == 404
