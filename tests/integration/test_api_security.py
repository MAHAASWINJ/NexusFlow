"""API security against a real PostgreSQL: authentication, authorization, rate limits, audit, headers."""

from __future__ import annotations

import os
import secrets

import psycopg
import pytest

from nexusflow.config import get_settings

pytestmark = pytest.mark.integration
PASSWORD = "integration-" + secrets.token_hex(8)


@pytest.fixture(scope="module")
def client():
    s = get_settings()
    try:
        psycopg.connect(s.warehouse_dsn, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    os.environ["LIVE_FEED_ENABLED"] = "false"  # no Kafka consumer inside the test app
    get_settings.cache_clear()
    from fastapi.testclient import TestClient

    from nexusflow.api.main import app
    from nexusflow.api.security import create_user, ensure_schema, limiter

    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        ensure_schema(conn)
        for name, role in (("t_viewer", "viewer"), ("t_analyst", "analyst"), ("t_admin", "admin")):
            create_user(conn, name, PASSWORD, role)
    limiter.reset()
    with TestClient(app) as c:
        yield c
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM auth.users WHERE username LIKE 't\\_%'")
    os.environ.pop("LIVE_FEED_ENABLED", None)
    get_settings.cache_clear()


def login(client, user: str, password: str = PASSWORD):
    return client.post("/api/v1/auth/login", json={"username": user, "password": password})


_tokens: dict[str, str] = {}


def bearer(client, user: str) -> dict[str, str]:
    """One login per user for the whole module: logins are rate limited (10/min per client), as intended."""
    if user not in _tokens:
        r = login(client, user)
        assert r.status_code == 200, r.text
        _tokens[user] = r.json()["access_token"]
    return {"Authorization": f"Bearer {_tokens[user]}"}


def test_anonymous_requests_are_rejected_but_health_is_public(client):
    assert client.get("/health").status_code == 200
    for path in ("/api/v1/analytics/overview", "/api/v1/models", "/api/v1/realtime", "/api/v1/monitoring/alerts"):
        r = client.get(path)
        assert r.status_code == 401 and r.headers["www-authenticate"] == "Bearer", path
    assert client.post("/api/v1/models/fraud-detector/promote", json={"version": "1"}).status_code == 401
    assert client.get("/api/v1/models", headers={"Authorization": "Bearer not.a.token"}).status_code == 401


def test_login_success_and_failure(client):
    r = login(client, "t_viewer")
    assert r.status_code == 200 and r.json()["role"] == "viewer" and r.json()["token_type"] == "bearer"
    assert login(client, "t_viewer", "wrong-password-123").status_code == 401
    assert login(client, "nobody_here", "wrong-password-123").status_code == 401  # same answer for unknown users
    me = client.get("/api/v1/auth/me", headers=bearer(client, "t_analyst")).json()
    assert me["role"] == "analyst" and "predict" in me["permissions"] and "admin" not in me["permissions"]


def test_role_based_access(client):
    viewer, analyst, admin = (bearer(client, u) for u in ("t_viewer", "t_analyst", "t_admin"))
    assert client.get("/api/v1/monitoring/alerts", headers=viewer).status_code == 200
    # viewers cannot run predictions or operations
    assert (
        client.post(
            "/api/v1/predict/fraud", json={"customer_id": "C000001", "amount_usd": 10}, headers=viewer
        ).status_code
        == 403
    )
    assert client.post("/api/v1/monitoring/data-quality/run", headers=viewer).status_code == 403
    # only admins promote models or manage users
    for h in (viewer, analyst):
        assert client.post("/api/v1/models/fraud-detector/promote", json={"version": "1"}, headers=h).status_code == 403
        assert client.get("/api/v1/auth/users", headers=h).status_code == 403
    users = client.get("/api/v1/auth/users", headers=admin)
    assert users.status_code == 200 and {"t_viewer", "t_admin"} <= {u["username"] for u in users.json()}
    assert all("password" not in k for u in users.json() for k in u)  # hashes never leave the server


def test_input_validation(client):
    analyst = bearer(client, "t_analyst")
    assert client.get("/api/v1/predict/purchase/DROP TABLE", headers=analyst).status_code == 422
    assert (
        client.post(
            "/api/v1/predict/fraud", json={"customer_id": "C000001", "amount_usd": -5}, headers=analyst
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/auth/users",
            headers=bearer(client, "t_admin"),
            json={"username": "Bad Name", "password": "x", "role": "root"},
        ).status_code
        == 422
    )


def test_audit_log_records_security_events(client):
    login(client, "t_viewer", "wrong-password-456")
    client.post("/api/v1/models/fraud-detector/promote", json={"version": "1"}, headers=bearer(client, "t_viewer"))
    with psycopg.connect(get_settings().warehouse_dsn) as conn:
        actions = {
            r[0]
            for r in conn.execute(
                "SELECT action FROM monitoring.audit_log WHERE at > now() - interval '2 minutes'"
            ).fetchall()
        }
    assert {"login_failed", "login", "forbidden"} <= actions


def test_security_headers_and_cors(client):
    r = client.get("/health")
    assert r.headers["x-content-type-options"] == "nosniff" and r.headers["x-frame-options"] == "DENY"
    assert "frame-ancestors 'none'" in r.headers["content-security-policy"]
    allowed = client.get("/health", headers={"Origin": "http://127.0.0.1:15173"})
    assert allowed.headers.get("access-control-allow-origin") == "http://127.0.0.1:15173"
    evil = client.get("/health", headers={"Origin": "https://evil.example"})
    assert "access-control-allow-origin" not in evil.headers


def test_websocket_requires_a_token(client):
    from starlette.websockets import WebSocketDisconnect

    with pytest.raises(WebSocketDisconnect) as exc, client.websocket_connect("/ws/live") as ws:
        ws.receive_json()
    assert exc.value.code == 4401
    token = bearer(client, "t_viewer")["Authorization"].removeprefix("Bearer ")
    with client.websocket_connect(f"/ws/live?token={token}") as ws:
        assert ws.receive_json()["type"] == "snapshot"


def test_login_is_rate_limited(client):
    from nexusflow.api.security import limiter

    limiter.reset()
    limit = get_settings().rate_limit_login_per_minute
    codes = [login(client, "t_viewer", "wrong-password-789").status_code for _ in range(limit + 2)]
    assert codes[:limit] == [401] * limit and codes[-1] == 429
    limiter.reset()
