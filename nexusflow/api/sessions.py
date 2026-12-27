"""What must be known about sessions beyond the signed token: revocation, WebSocket tickets, shared rate limits.

Everything is in PostgreSQL, so several API processes agree. A revocation applies at once in the process that
made it and within ``CACHE_S`` seconds in the others.
"""

from __future__ import annotations

import hashlib
import logging
import secrets
import threading
import time
from datetime import UTC, datetime

from nexusflow.api import db

log = logging.getLogger("nexusflow.api.sessions")

CACHE_S = 5.0
TICKET_S = 30

DDL = """
ALTER TABLE auth.users ADD COLUMN IF NOT EXISTS tokens_valid_after TIMESTAMPTZ;
CREATE TABLE IF NOT EXISTS auth.revoked_sessions (sid TEXT PRIMARY KEY, expires_at TIMESTAMPTZ NOT NULL);
CREATE TABLE IF NOT EXISTS auth.ws_tickets (
    ticket_sha256 TEXT PRIMARY KEY, token_claims JSONB NOT NULL, expires_at TIMESTAMPTZ NOT NULL);
CREATE UNLOGGED TABLE IF NOT EXISTS auth.rate_counters (
    bucket TEXT NOT NULL, slot BIGINT NOT NULL, hits INT NOT NULL, PRIMARY KEY (bucket, slot));
"""

_checked: dict[str, tuple[float, bool]] = {}
_lock = threading.Lock()


def is_active(sid: str, subject: str, issued_at: float, account: bool) -> bool:
    """False once the session was signed out, or its account was disabled, changed or deleted."""
    key = f"{sid}:{issued_at}"
    now = time.monotonic()
    with _lock:
        known = _checked.get(key)
        if known and now - known[0] < CACHE_S:
            return known[1]
    row = db.one(
        "SELECT NOT EXISTS (SELECT 1 FROM auth.revoked_sessions WHERE sid = %s) AS open, "
        "EXISTS (SELECT 1 FROM auth.users WHERE username = %s AND NOT disabled "
        "AND (tokens_valid_after IS NULL OR tokens_valid_after <= to_timestamp(%s))) AS account_ok",
        (sid, subject, issued_at),
    )
    active = bool(row and row["open"] and (row["account_ok"] or not account))
    with _lock:
        if len(_checked) > 10_000:
            _checked.clear()
        _checked[key] = (now, active)
    return active


def revoke(sid: str, expires_at: datetime) -> None:
    db.execute("DELETE FROM auth.revoked_sessions WHERE expires_at < now()")  # their tokens have expired anyway
    db.execute(
        "INSERT INTO auth.revoked_sessions (sid, expires_at) VALUES (%s, %s) ON CONFLICT DO NOTHING", (sid, expires_at)
    )
    forget()


def forget() -> None:
    with _lock:
        _checked.clear()


# ------------------------------------------------------------------ WebSocket tickets
def new_ticket(claims: dict) -> str:
    """A browser cannot send headers with a WebSocket. The address carries this instead of the token: it works
    once, for 30 seconds, and only its hash is stored."""
    import json

    ticket = secrets.token_urlsafe(32)
    db.execute("DELETE FROM auth.ws_tickets WHERE expires_at < now()")
    db.execute(
        "INSERT INTO auth.ws_tickets VALUES (%s, %s, now() + make_interval(secs => %s))",
        (hashlib.sha256(ticket.encode()).hexdigest(), json.dumps(claims), TICKET_S),
    )
    return ticket


def redeem_ticket(ticket: str) -> dict | None:
    row = db.one(
        "DELETE FROM auth.ws_tickets WHERE ticket_sha256 = %s RETURNING token_claims, expires_at > now() AS valid",
        (hashlib.sha256(ticket.encode()).hexdigest(),),
    )
    return row["token_claims"] if row and row["valid"] else None


# ------------------------------------------------------------------ shared rate limit
class SharedRateLimiter:
    """Sliding-window estimate from two counters per bucket: this window's hits plus the still relevant share of
    the previous window's. One statement per request. Refused requests count too."""

    def check(self, key: str, limit: int, window_s: float = 60.0) -> float | None:
        now = datetime.now(UTC).timestamp()
        slot = int(now // window_s)
        into = (now % window_s) / window_s
        row = db.one(
            "WITH hit AS (INSERT INTO auth.rate_counters AS c VALUES (%(b)s, %(s)s, 1) "
            "ON CONFLICT (bucket, slot) DO UPDATE SET hits = c.hits + 1 RETURNING hits) "
            "SELECT (SELECT hits FROM hit) AS current, "
            "coalesce((SELECT hits FROM auth.rate_counters WHERE bucket = %(b)s AND slot = %(s)s - 1), 0) AS previous",
            {"b": key, "s": slot},
        )
        if row is None:
            return None
        if row["current"] == 1:  # once per bucket and window
            db.execute("DELETE FROM auth.rate_counters WHERE bucket = %s AND slot < %s", (key, slot - 1))
        if row["previous"] * (1 - into) + row["current"] <= limit:
            return None
        return max(window_s * (1 - into), 0.1)

    def reset(self) -> None:
        db.execute("TRUNCATE auth.rate_counters")
