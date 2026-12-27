"""Login, current identity and user management."""

from __future__ import annotations

from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from nexusflow.api import db, sessions
from nexusflow.api.security import (
    Principal,
    audit,
    authenticate,
    current_principal,
    issue_token,
    renew_token,
    require,
    set_disabled,
)
from nexusflow.config import get_settings

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


class LoginIn(BaseModel):
    username: str = Field(min_length=3, max_length=32)
    password: str = Field(min_length=1, max_length=256)


class UserIn(BaseModel):
    username: str = Field(pattern=r"^[a-z][a-z0-9_.-]{2,31}$")
    password: str = Field(min_length=12, max_length=256)
    role: str = Field(pattern=r"^(viewer|analyst|admin)$")


@router.post("/login")
def login(body: LoginIn, request: Request) -> dict[str, Any]:
    principal = authenticate(body.username, body.password)
    if principal is None:
        audit(None, "login_failed", request, 401, {"username": body.username.lower()})
        raise HTTPException(401, "invalid username or password")
    audit(principal, "login", request, 200)
    ttl = get_settings().jwt_ttl_minutes
    return {
        "access_token": issue_token(principal.subject, principal.role, account=True),
        "token_type": "bearer",
        "expires_in": ttl * 60,
        "username": principal.subject,
        "role": principal.role,
    }


@router.post("/refresh")
def refresh(principal: Principal = Depends(current_principal)) -> dict[str, Any]:  # noqa: B008
    """A new token for a session in use."""
    token = renew_token(principal)
    return {"access_token": token, "token_type": "bearer", "expires_in": get_settings().jwt_ttl_minutes * 60}


@router.post("/logout", status_code=204)
def logout(principal: Principal = Depends(current_principal)) -> None:  # noqa: B008
    """Ends the session everywhere: every token issued for it stops working."""
    sessions.revoke(principal.sid, datetime.now(UTC) + timedelta(hours=get_settings().session_max_hours + 1))


@router.post("/ws-ticket")
def ws_ticket(principal: Principal = Depends(require("read"))) -> dict[str, Any]:  # noqa: B008
    return {"ticket": sessions.new_ticket(asdict(principal)), "expires_in": sessions.TICKET_S}


@router.post("/users/{username}/disable", dependencies=[Depends(require("admin"))])
def disable(username: str, principal: Principal = Depends(current_principal)) -> dict[str, Any]:  # noqa: B008
    if username == principal.subject:
        raise HTTPException(409, "you cannot disable your own account")
    if not set_disabled(username, True):
        raise HTTPException(404, "no such user")
    return {"username": username, "disabled": True}


@router.post("/users/{username}/enable", dependencies=[Depends(require("admin"))])
def enable(username: str) -> dict[str, Any]:
    if not set_disabled(username, False):
        raise HTTPException(404, "no such user")
    return {"username": username, "disabled": False}


@router.get("/me")
def me(principal: Principal = Depends(current_principal)) -> dict[str, Any]:  # noqa: B008
    from nexusflow.api.security import PERMISSIONS

    return {"username": principal.subject, "role": principal.role, "permissions": sorted(PERMISSIONS[principal.role])}


@router.get("/users", dependencies=[Depends(require("admin"))])
def users() -> list[dict[str, Any]]:
    return db.rows("SELECT username, role, disabled, created_at, last_login_at FROM auth.users ORDER BY username")


@router.post("/users", dependencies=[Depends(require("admin"))])
def create(body: UserIn) -> dict[str, Any]:
    from nexusflow.api.security import create_user

    with db.pool().connection() as conn:
        create_user(conn, body.username, body.password, body.role)
    sessions.forget()
    return {"username": body.username, "role": body.role}


@router.get("/audit", dependencies=[Depends(require("admin"))])
def audit_log(limit: int = 100) -> list[dict[str, Any]]:
    return db.rows(
        "SELECT at, subject, role, action, method, path, status, client, detail FROM monitoring.audit_log "
        "ORDER BY at DESC LIMIT %s",
        (min(max(limit, 1), 1000),),
    )
