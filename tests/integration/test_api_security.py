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


def test_websocket_needs_a_ticket_that_works_once(client):
    from starlette.websockets import WebSocketDisconnect

    auth = bearer(client, "t_viewer")
    token = auth["Authorization"].removeprefix("Bearer ")

    def refused(query: str) -> bool:
        with pytest.raises(WebSocketDisconnect) as exc, client.websocket_connect(f"/ws/live{query}") as ws:
            ws.receive_json()
        return exc.value.code == 4401

    assert refused("") and refused("?ticket=guess") and refused(f"?token={token}")
    ticket = client.post("/api/v1/auth/ws-ticket", headers=auth).json()["ticket"]
    with client.websocket_connect(f"/ws/live?ticket={ticket}") as ws:
        assert ws.receive_json()["type"] == "snapshot"
    assert refused(f"?ticket={ticket}")


def me(client, token: str) -> int:
    return client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"}).status_code


def test_signing_out_ends_the_session_and_its_renewed_tokens(client):
    first = login(client, "t_viewer").json()["access_token"]
    renewed = client.post("/api/v1/auth/refresh", headers={"Authorization": f"Bearer {first}"}).json()["access_token"]
    other = login(client, "t_viewer").json()["access_token"]
    assert renewed != first and me(client, renewed) == 200
    assert client.post("/api/v1/auth/logout", headers={"Authorization": f"Bearer {renewed}"}).status_code == 204
    assert [me(client, t) for t in (first, renewed, other)] == [401, 401, 200]  # only this session


def test_disabling_or_changing_an_account_ends_its_sessions(client):
    from nexusflow.api.security import create_user, limiter

    limiter.reset()
    admin, s = bearer(client, "t_admin"), get_settings()
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        create_user(conn, "t_leaver", PASSWORD, "analyst")
    token = login(client, "t_leaver").json()["access_token"]
    assert me(client, token) == 200
    assert client.post("/api/v1/auth/users/t_leaver/disable", headers=bearer(client, "t_analyst")).status_code == 403
    assert client.post("/api/v1/auth/users/t_leaver/disable", headers=admin).json()["disabled"]
    assert me(client, token) == 401 and login(client, "t_leaver").status_code == 401
    client.post("/api/v1/auth/users/t_leaver/enable", headers=admin)
    assert me(client, token) == 401  # the old session stays ended
    token = login(client, "t_leaver").json()["access_token"]
    body = {"username": "t_leaver", "password": PASSWORD, "role": "viewer"}
    assert client.post("/api/v1/auth/users", json=body, headers=admin).status_code == 200
    assert me(client, token) == 401  # it still said "analyst"
    assert client.post("/api/v1/auth/users/t_admin/disable", headers=admin).status_code == 409


def test_session_cannot_be_renewed_forever_nor_from_a_minted_token(client):
    import time

    from nexusflow.api.security import issue_token

    age = get_settings().session_max_hours * 3600
    old = issue_token("t_viewer", "viewer", account=True, started_at=time.time() - age)
    minted = issue_token("t_viewer", "viewer")
    for token, status in ((old, 401), (minted, 403)):
        r = client.post("/api/v1/auth/refresh", headers={"Authorization": f"Bearer {token}"})
        assert r.status_code == status


def test_rate_limit_is_shared_between_processes(client):
    from nexusflow.api.sessions import SharedRateLimiter

    one, other, key = SharedRateLimiter(), SharedRateLimiter(), f"test:{secrets.token_hex(4)}"
    window = 3600.0  # so that the test cannot run across the end of a window
    answers = [store.check(key, 6, window) for store in (one, other) * 4]
    assert answers[:6] == [None] * 6 and all(a and 0 < a <= window for a in answers[6:])
    assert one.check(f"{key}:else", 6, window) is None


def test_login_is_rate_limited(client):
    from nexusflow.api.security import limiter

    limiter.reset()
    limit = get_settings().rate_limit_login_per_minute
    codes = [login(client, "t_viewer", "wrong-password-789").status_code for _ in range(limit + 2)]
    assert codes[:limit] == [401] * limit and codes[-1] == 429
    limiter.reset()
