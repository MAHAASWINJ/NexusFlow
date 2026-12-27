"""Authentication, authorization, rate limiting and audit logging for the API.

* Passwords: scrypt (standard library) with a per-user random salt; constant-time comparison.
* Tokens: JWT (HS256) signed with ``JWT_SECRET`` from the environment; short-lived, renewed while in use for up to
  12 hours, and revocable (``nexusflow.api.sessions``): signing out, disabling or changing an account ends them.
* Roles map to permissions; endpoints declare the permission they need (``Depends(require("predict"))``).
* Internal callers (end-to-end and reliability scripts, benchmarks, tests) use a ``service`` token minted
  from the same secret, so internal communication keeps working without a user account.
* Rate limits: sliding window per authenticated subject, or per client address when anonymous; in memory, or in
  PostgreSQL (``RATE_LIMIT_STORE=postgres``) when several API processes must share them.
* Audit log: logins, authentication failures, authorization denials and every state-changing request
  are written to ``monitoring.audit_log``.

User management:
    python -m nexusflow.api.security create-user alice --role analyst      (password prompted)
    python -m nexusflow.api.security service-token                         (prints a service token)
"""

from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import hmac
import json
import logging
import os
import secrets
import threading
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import jwt
from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from nexusflow.config import get_settings

log = logging.getLogger("nexusflow.api.security")

PERMISSIONS: dict[str, frozenset[str]] = {
    "viewer": frozenset({"read"}),
    "analyst": frozenset({"read", "predict", "operate"}),
    "admin": frozenset({"read", "predict", "operate", "admin"}),
    "service": frozenset({"read", "predict", "operate"}),  # internal automation: never "admin"
}
ROLES = tuple(PERMISSIONS)
ALGORITHM = "HS256"
ISSUER = "nexusflow"

DDL = """
CREATE SCHEMA IF NOT EXISTS auth;
CREATE TABLE IF NOT EXISTS auth.users (
    username TEXT PRIMARY KEY CHECK (username ~ '^[a-z][a-z0-9_.-]{2,31}$'),
    password_hash TEXT NOT NULL, role TEXT NOT NULL CHECK (role IN ('viewer', 'analyst', 'admin')),
    disabled BOOLEAN NOT NULL DEFAULT false, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login_at TIMESTAMPTZ);
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.audit_log (
    id BIGSERIAL PRIMARY KEY, at TIMESTAMPTZ NOT NULL DEFAULT now(), subject TEXT, role TEXT,
    action TEXT NOT NULL, method TEXT, path TEXT, status INT, client TEXT, detail JSONB);
CREATE INDEX IF NOT EXISTS audit_log_at ON monitoring.audit_log (at);
"""

# --------------------------------------------------------------------------- passwords

SCRYPT_N, SCRYPT_R, SCRYPT_P = 2**14, 8, 1


def hash_password(password: str) -> str:
    if len(password) < 12:
        raise ValueError("password must be at least 12 characters")
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=SCRYPT_N, r=SCRYPT_R, p=SCRYPT_P, dklen=32)
    b64 = base64.b64encode
    return f"scrypt${SCRYPT_N}${SCRYPT_R}${SCRYPT_P}${b64(salt).decode()}${b64(digest).decode()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        scheme, n, r, p, salt, digest = stored.split("$")
        if scheme != "scrypt":
            return False
        actual = hashlib.scrypt(password.encode(), salt=base64.b64decode(salt), n=int(n), r=int(r), p=int(p), dklen=32)
        return hmac.compare_digest(actual, base64.b64decode(digest))
    except (ValueError, TypeError):
        return False


# Verifying against a dummy hash for unknown users keeps login timing independent of whether a user exists.
_DUMMY_HASH = hash_password(secrets.token_urlsafe(16))

# --------------------------------------------------------------------------- tokens


@dataclass(frozen=True)
class Principal:
    subject: str
    role: str
    sid: str = ""  # one per sign-in; kept when the token is renewed
    issued_at: float = 0.0
    started_at: float = 0.0  # of the session
    expires_at: float = 0.0
    account: bool = False  # signed in as a user of auth.users, as opposed to a token minted with the secret

    def can(self, permission: str) -> bool:
        return permission in PERMISSIONS.get(self.role, frozenset())


def _secret() -> str:
    return get_settings().jwt_secret.get_secret_value()


def issue_token(subject: str, role: str, minutes: int | None = None, *, account: bool = False,
                sid: str | None = None, started_at: float | None = None) -> str:  # fmt: skip
    if role not in PERMISSIONS:
        raise ValueError(f"unknown role {role}")
    now = datetime.now(UTC)
    ttl = minutes if minutes is not None else get_settings().jwt_ttl_minutes
    claims = {
        "sub": subject,
        "role": role,
        "iss": ISSUER,
        "iat": now.timestamp(),  # with fractions: a password change must not end a sign-in of the same second
        "nbf": now,
        "exp": now + timedelta(minutes=ttl),
        "jti": uuid.uuid4().hex,
        "sid": sid or uuid.uuid4().hex,
        "auth_time": started_at or now.timestamp(),
        "account": account,
    }
    return jwt.encode(claims, _secret(), algorithm=ALGORITHM)


def decode_token(token: str) -> Principal:
    try:
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=[ALGORITHM],
            issuer=ISSUER,
            options={"require": ["exp", "iat", "sub", "role", "iss", "sid"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(401, "token expired", headers={"WWW-Authenticate": "Bearer"}) from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(401, "invalid token", headers={"WWW-Authenticate": "Bearer"}) from exc
    if claims["role"] not in PERMISSIONS:
        raise HTTPException(401, "invalid token", headers={"WWW-Authenticate": "Bearer"})
    return Principal(claims["sub"], claims["role"], str(claims["sid"]), float(claims["iat"]),
                     float(claims.get("auth_time", claims["iat"])), float(claims["exp"]),
                     bool(claims.get("account")))  # fmt: skip


def ensure_active(p: Principal) -> Principal:
    from nexusflow.api import sessions

    if time.time() >= p.expires_at or not sessions.is_active(p.sid, p.subject, p.issued_at, p.account):
        raise HTTPException(401, "session ended", headers={"WWW-Authenticate": "Bearer"})
    return p


def renew_token(p: Principal) -> str:
    """A new token for the same session, until the session is SESSION_MAX_HOURS old."""
    if not p.account:
        raise HTTPException(403, "only a signed-in user's session can be renewed")
    left = p.started_at + get_settings().session_max_hours * 3600 - time.time()
    if left <= 60:
        raise HTTPException(401, "session too old; sign in again", headers={"WWW-Authenticate": "Bearer"})
    minutes = min(get_settings().jwt_ttl_minutes, int(left // 60))
    return issue_token(p.subject, p.role, minutes, account=True, sid=p.sid, started_at=p.started_at)


def service_token(minutes: int = 60) -> str:
    """Token for internal automation (scripts, tests, benchmarks) running with access to the secret."""
    return issue_token("service:internal", "service", minutes)


_bearer = HTTPBearer(auto_error=False)


def current_principal(request: Request, creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> Principal:  # noqa: B008
    if creds is None or creds.scheme.lower() != "bearer":
        audit(None, "auth_missing", request, 401)
        raise HTTPException(401, "authentication required", headers={"WWW-Authenticate": "Bearer"})
    try:
        principal = ensure_active(decode_token(creds.credentials))
    except HTTPException as exc:
        audit(None, "auth_invalid", request, 401, {"reason": exc.detail})
        raise
    request.state.principal = principal
    return principal


def require(permission: str):
    """FastAPI dependency: the caller must hold ``permission``."""

    def check(request: Request, principal: Principal = Depends(current_principal)) -> Principal:  # noqa: B008
        if not principal.can(permission):
            audit(principal, "forbidden", request, 403, {"needs": permission})
            raise HTTPException(403, f"role '{principal.role}' lacks permission '{permission}'")
        return principal

    return check


# --------------------------------------------------------------------------- users


def ensure_schema(conn) -> None:
    from nexusflow.api import sessions
    from nexusflow.warehouse.roles import run_ddl

    run_ddl(conn, DDL + sessions.DDL)


def authenticate(username: str, password: str) -> Principal | None:
    from nexusflow.api import db

    row = db.one(
        "SELECT username, password_hash, role, disabled FROM auth.users WHERE username = %s", (username.lower(),)
    )
    if row is None:
        verify_password(password, _DUMMY_HASH)  # same work as a real check
        return None
    if not verify_password(password, row["password_hash"]) or row["disabled"]:
        return None
    db.execute("UPDATE auth.users SET last_login_at = now() WHERE username = %s", (row["username"],))
    return Principal(row["username"], row["role"])


def create_user(conn, username: str, password: str, role: str) -> None:
    if role not in ("viewer", "analyst", "admin"):
        raise ValueError("role must be viewer, analyst or admin")
    conn.execute(
        "INSERT INTO auth.users (username, password_hash, role) VALUES (%s, %s, %s) "
        "ON CONFLICT (username) DO UPDATE SET password_hash = EXCLUDED.password_hash, role = EXCLUDED.role, "
        "disabled = false, tokens_valid_after = now()",  # sessions with the old password or role end
        (username.lower(), hash_password(password), role),
    )


def set_disabled(username: str, disabled: bool) -> bool:
    from nexusflow.api import db, sessions

    changed = db.execute(
        "UPDATE auth.users SET disabled = %s, tokens_valid_after = now() WHERE username = %s", (disabled, username)
    )
    sessions.forget()
    return bool(changed)


# --------------------------------------------------------------------------- rate limiting


class RateLimiter:
    """Sliding-window limiter in process memory, for a single API process."""

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def check(self, key: str, limit: int, window_s: float = 60.0) -> float | None:
        """Record a hit; return None if allowed, else seconds until the next request would be allowed."""
        now = time.monotonic()
        with self._lock:
            hits = self._hits[key]
            while hits and now - hits[0] > window_s:
                hits.popleft()
            if len(hits) >= limit:
                return max(window_s - (now - hits[0]), 0.1)
            hits.append(now)
            return None

    def reset(self) -> None:
        with self._lock:
            self._hits.clear()


class ConfiguredLimiter:
    """The store named by RATE_LIMIT_STORE. If PostgreSQL is down, each process limits on its own meanwhile."""

    def __init__(self) -> None:
        self.memory = RateLimiter()

    def _shared(self):
        from nexusflow.api.sessions import SharedRateLimiter

        return SharedRateLimiter() if get_settings().rate_limit_store == "postgres" else None

    def check(self, key: str, limit: int, window_s: float = 60.0) -> float | None:
        if shared := self._shared():
            try:
                return shared.check(key, limit, window_s)
            except Exception as exc:
                log.warning("shared rate limit unavailable, limiting in this process: %s", type(exc).__name__)
        return self.memory.check(key, limit, window_s)

    def reset(self) -> None:
        self.memory.reset()
        if shared := self._shared():
            shared.reset()


limiter = ConfiguredLimiter()


def rate_limit_key(request: Request) -> tuple[str, int]:
    """(bucket key, limit per minute) for a request."""
    s = get_settings()
    path = request.url.path
    client = request.client.host if request.client else "unknown"
    if path == "/api/v1/auth/login":
        return f"login:{client}", s.rate_limit_login_per_minute
    auth = request.headers.get("authorization", "")
    subject = client
    if auth.lower().startswith("bearer "):
        try:
            p = decode_token(auth[7:])
            if p.role == "service":
                return f"service:{p.subject}", s.rate_limit_service_per_minute
            subject = f"user:{p.subject}"
        except HTTPException:
            pass
    return f"api:{subject}", s.rate_limit_per_minute


# --------------------------------------------------------------------------- audit log


def audit(
    principal: Principal | None, action: str, request: Request | None, status: int | None, detail: dict | None = None
) -> None:
    """Best effort: an audit write failure is logged, never turned into a request failure."""
    try:
        from nexusflow.api import db

        db.execute(
            "INSERT INTO monitoring.audit_log (subject, role, action, method, path, status, client, detail) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                principal.subject if principal else None,
                principal.role if principal else None,
                action,
                request.method if request else None,
                request.url.path if request else None,
                status,
                request.client.host if request and request.client else None,
                json.dumps(detail or {}),
            ),
        )
    except Exception as exc:
        log.warning("audit log write failed (%s): %s", action, exc)


# --------------------------------------------------------------------------- CLI


def main() -> None:
    import psycopg

    p = argparse.ArgumentParser(prog="python -m nexusflow.api.security")
    sub = p.add_subparsers(dest="cmd", required=True)
    cu = sub.add_parser("create-user")
    cu.add_argument("username")
    cu.add_argument("--role", choices=("viewer", "analyst", "admin"), default="viewer")
    st = sub.add_parser("service-token")
    st.add_argument("--minutes", type=int, default=60)
    args = p.parse_args()
    if args.cmd == "service-token":
        print(service_token(args.minutes))
        return
    password = os.environ.get("NEXUSFLOW_NEW_PASSWORD")
    if not password and args.username == "admin":  # how the AWS task definition passes it
        password = os.environ.get("ADMIN_PASSWORD")
    password = password or getpass.getpass(f"Password for {args.username}: ")
    with psycopg.connect(get_settings().warehouse_dsn, autocommit=True) as conn:
        ensure_schema(conn)
        create_user(conn, args.username, password, args.role)
    print(f"user {args.username} ({args.role}) saved")


if __name__ == "__main__":
    main()
