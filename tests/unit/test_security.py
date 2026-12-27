"""Security primitives: password hashing, tokens, permissions, rate limiting (no services needed)."""

from __future__ import annotations

import base64
import json
import time
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from fastapi import HTTPException

from nexusflow.api import security as sec
from nexusflow.config import get_settings


def test_password_hash_roundtrip_and_salting():
    h1, h2 = sec.hash_password("correct horse battery"), sec.hash_password("correct horse battery")
    assert h1 != h2 and h1.startswith("scrypt$")  # random salt per hash
    assert sec.verify_password("correct horse battery", h1)
    assert not sec.verify_password("correct horse batterY", h1)
    assert not sec.verify_password("anything", "not-a-hash")
    assert not sec.verify_password("anything", "bcrypt$1$2$3$4$5")


def test_short_passwords_are_rejected():
    with pytest.raises(ValueError):
        sec.hash_password("short")


def test_token_roundtrip_and_permissions():
    p = sec.decode_token(sec.issue_token("alice", "analyst"))
    assert (p.subject, p.role) == ("alice", "analyst")
    assert p.can("read") and p.can("predict") and p.can("operate") and not p.can("admin")
    assert not sec.Principal("svc", "service").can("admin")  # automation can never administer
    assert not sec.Principal("x", "viewer").can("predict")


def _expect_401(token: str, detail: str = "invalid token"):
    with pytest.raises(HTTPException) as exc:
        sec.decode_token(token)
    assert exc.value.status_code == 401 and exc.value.detail == detail


def test_tampered_token_is_rejected():
    header, payload, sig = sec.issue_token("bob", "viewer").split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=="))
    claims["role"] = "admin"  # privilege escalation attempt
    forged = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    _expect_401(f"{header}.{forged}.{sig}")


def test_wrong_secret_expired_and_none_algorithm_are_rejected():
    now = datetime.now(UTC)
    base = {
        "sub": "eve",
        "role": "admin",
        "iss": "nexusflow",
        "sid": "s",
        "iat": now,
        "exp": now + timedelta(minutes=5),
    }
    _expect_401(jwt.encode(base, "not-the-secret", algorithm="HS256"))
    _expect_401(
        jwt.encode(
            {**base, "exp": now - timedelta(seconds=1)}, get_settings().jwt_secret.get_secret_value(), algorithm="HS256"
        ),
        "token expired",
    )
    _expect_401(jwt.encode(base, None, algorithm="none"))  # "alg: none" attack
    _expect_401(
        jwt.encode({**base, "iss": "someone-else"}, get_settings().jwt_secret.get_secret_value(), algorithm="HS256")
    )
    _expect_401(jwt.encode({**base, "role": "root"}, get_settings().jwt_secret.get_secret_value(), algorithm="HS256"))
    _expect_401("garbage")


def test_service_tokens_are_short_lived_service_principals():
    token = sec.service_token(minutes=5)
    claims = jwt.decode(token, options={"verify_signature": False})
    assert claims["role"] == "service" and claims["exp"] - claims["iat"] <= 5 * 60


def test_rate_limiter_sliding_window():
    rl = sec.RateLimiter()
    assert all(rl.check("k", 3, window_s=0.5) is None for _ in range(3))
    retry = rl.check("k", 3, window_s=0.5)
    assert retry is not None and 0 < retry <= 0.5
    assert rl.check("other", 3, window_s=0.5) is None  # buckets are independent
    time.sleep(0.6)
    assert rl.check("k", 3, window_s=0.5) is None  # window slid
