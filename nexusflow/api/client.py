"""Authenticated HTTP client for internal callers (scripts, benchmarks, integration tests).

Uses a short-lived ``service`` token minted from ``JWT_SECRET``, so automation never needs a user account.
"""

from __future__ import annotations

import httpx

from nexusflow.api.security import service_token
from nexusflow.config import get_settings


def api_client(timeout: float = 60.0, minutes: int = 120) -> httpx.Client:
    s = get_settings()
    return httpx.Client(
        base_url=f"http://127.0.0.1:{s.api_port}",
        timeout=timeout,
        headers={"Authorization": f"Bearer {service_token(minutes)}"},
    )
