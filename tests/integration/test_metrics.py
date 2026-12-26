"""Prometheus /metrics endpoint against a real PostgreSQL (Kafka optional)."""

from __future__ import annotations

import os

import psycopg
import pytest

from nexusflow.config import get_settings

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def client():
    try:
        psycopg.connect(get_settings().warehouse_dsn, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    os.environ["LIVE_FEED_ENABLED"] = "false"
    get_settings.cache_clear()
    from fastapi.testclient import TestClient

    from nexusflow.api.main import app

    with TestClient(app) as c:
        yield c
    os.environ.pop("LIVE_FEED_ENABLED", None)
    get_settings.cache_clear()


def test_metrics_expose_every_platform_family(client):
    client.get("/health")  # at least one instrumented request
    r = client.get("/metrics")
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/plain")
    body = r.text
    for family in (
        "nexusflow_http_requests_total",
        "nexusflow_http_request_duration_seconds_bucket",
        "nexusflow_collector_up",
        "nexusflow_postgres_up",
        "nexusflow_service_up",
        "nexusflow_host_memory_available_bytes",
        "nexusflow_live_feed_connected",
    ):
        assert family in body, family
    assert 'nexusflow_collector_up{source="postgres"} 1.0' in body
    assert 'route="/health"' in body  # requests are labelled by route template, not raw path


def test_route_templates_keep_label_cardinality_low(client):
    from nexusflow.api.security import service_token

    h = {"Authorization": f"Bearer {service_token(5)}"}
    for cid in ("C000001", "C000002", "C000003"):
        client.get(f"/api/v1/analytics/customers/{cid}", headers=h)
    body = client.get("/metrics").text
    assert 'route="/api/v1/analytics/customers/{customer_id}"' in body
    assert "C000002" not in body


def test_metrics_refused_to_other_clients(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "metrics_allowed_clients", ["10.0.0.1"])
    assert client.get("/metrics").status_code == 403
