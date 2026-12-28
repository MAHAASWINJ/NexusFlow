"""Shopify GraphQL Admin API client.

Authentication is the client credentials grant of a Dev Dashboard app: client id and secret are exchanged for
an access token that lives 24 hours, renewed here before it expires. It works for stores in the same Shopify
organization as the app, which a development store of the same account is. A static Admin API token
(``SHOPIFY_ACCESS_TOKEN``) is supported for custom apps created in the store admin before Shopify ended that.

Credentials and tokens never appear in log lines or error messages.
"""

from __future__ import annotations

import http.client
import json
import logging
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from typing import Any

from nexusflow.config import Settings, get_settings
from nexusflow.connectors.base import ConfigurationError, SourceError
from nexusflow.tls import client_context

log = logging.getLogger("nexusflow.connectors.shopify")

_DOMAIN = re.compile(r"^[a-z0-9][a-z0-9-]*\.myshopify\.com$")
RENEW_BEFORE_S = 300
SCOPES = ("read_orders", "read_products", "read_inventory", "read_locations")


class Client:
    def __init__(
        self, s: Settings | None = None, base_url: str | None = None, sleep: Callable[[float], None] = time.sleep
    ) -> None:
        s = s or get_settings()
        domain = (s.shopify_store_domain or "").strip().lower()
        if not _DOMAIN.match(domain):  # also keeps the secret from being sent to any other host
            raise ConfigurationError("set SHOPIFY_STORE_DOMAIN to your store's address, e.g. my-store.myshopify.com")
        self._static = s.shopify_access_token.get_secret_value() if s.shopify_access_token else ""
        self._id, self._secret = s.shopify_client_id or "", ""
        if s.shopify_client_secret:
            self._secret = s.shopify_client_secret.get_secret_value()
        if not self._static and not (self._id and self._secret):
            raise ConfigurationError("set SHOPIFY_CLIENT_ID and SHOPIFY_CLIENT_SECRET (Dev Dashboard > your app)")
        self.domain, self.version = domain, s.shopify_api_version
        self.base = base_url or f"https://{domain}"  # the override exists for tests
        self._token, self._expires, self._sleep = "", 0.0, sleep
        self._lock = threading.Lock()
        self.scopes: str | None = None

    # ------------------------------------------------------------------ HTTP
    def _post(self, path: str, body: bytes, headers: dict[str, str]) -> dict[str, Any]:
        req = urllib.request.Request(self.base + path, data=body, headers={"Accept": "application/json", **headers})
        try:
            with urllib.request.urlopen(req, timeout=30, context=client_context()) as r:
                out = json.load(r)
        except urllib.error.HTTPError as exc:
            after = exc.headers.get("Retry-After", "")
            try:
                detail = _error_code(exc.read(2000))
            except (OSError, http.client.HTTPException):  # the status is known even if the connection then broke
                detail = ""
            message = f"Shopify answered HTTP {exc.code}{f' ({detail})' if detail else ''}"
            if exc.code == 429 or exc.code >= 500:
                raise SourceError(message, float(after) if after.replace(".", "", 1).isdigit() else 2.0) from exc
            raise _Refused(exc.code, message) from exc
        except (OSError, http.client.HTTPException, ValueError) as exc:
            raise SourceError(f"cannot reach {self.domain}: {type(exc).__name__}") from exc
        if not isinstance(out, dict):
            raise SourceError("Shopify sent an unexpected response")
        return out

    def token(self, renew: bool = False) -> str:
        if self._static:
            return self._static
        with self._lock:
            if renew or not self._token or time.time() > self._expires - RENEW_BEFORE_S:
                form = {"grant_type": "client_credentials", "client_id": self._id, "client_secret": self._secret}
                try:
                    r = self._post(
                        "/admin/oauth/access_token",
                        urllib.parse.urlencode(form).encode(),
                        {"Content-Type": "application/x-www-form-urlencoded"},
                    )
                except _Refused as exc:
                    raise ConfigurationError(
                        f"{exc}: check the client id and secret, that the app is installed on the store, and that "
                        "app and store belong to the same Shopify organization"
                    ) from exc
                self._token, self._expires = str(r["access_token"]), time.time() + float(r.get("expires_in", 3600))
                self.scopes = r.get("scope")
                log.info("Shopify access token issued, valid for %.0f h", float(r.get("expires_in", 3600)) / 3600)
            return self._token

    # ------------------------------------------------------------------ GraphQL
    def query(self, document: str, variables: dict[str, Any] | None = None, attempts: int = 6) -> dict[str, Any]:
        """Runs one operation. Waits out the cost limit, renews a rejected token once, retries outages."""
        body = json.dumps({"query": document, "variables": variables or {}}).encode()
        path = f"/admin/api/{self.version}/graphql.json"
        renewed = renew = False
        for attempt in range(1, attempts + 1):
            try:  # fetching a token can fail like any other request, and is retried like one
                token = self.token(renew)
                renew = False
                r = self._post(path, body, {"Content-Type": "application/json", "X-Shopify-Access-Token": token})
            except _Refused as exc:
                if exc.status == 401 and not renewed and not self._static:
                    renewed = renew = True
                    continue
                raise ConfigurationError(f"{exc}: the app's access was revoked or lacks a scope") from exc
            except SourceError as exc:
                if attempt == attempts:
                    raise
                self._sleep(max(exc.retry_after or 0, min(2.0**attempt / 2, 30)))
                continue
            errors = r.get("errors") or []
            codes = {(e.get("extensions") or {}).get("code") for e in errors if isinstance(e, dict)}
            status = ((r.get("extensions") or {}).get("cost") or {}).get("throttleStatus") or {}
            if "THROTTLED" in codes:
                if attempt == attempts:
                    raise SourceError("Shopify's query cost limit is exhausted", 10.0)
                self._sleep(self._refill_s(r, status) or 1.0)
                continue
            if "MAX_COST_EXCEEDED" in codes:
                raise QueryTooExpensive("the query costs more than Shopify allows for one request")
            if "ACCESS_DENIED" in codes:
                raise ConfigurationError(f"Shopify denied access: {errors[0].get('message', '')[:300]}")
            if errors:
                first = errors[0].get("message", "") if isinstance(errors[0], dict) else str(errors)
                raise SourceError(f"GraphQL error: {str(first)[:300]}")
            wait = self._refill_s(r, status)
            if wait:  # leave room for the next request of the same size instead of running into the limit
                self._sleep(wait)
            data: dict[str, Any] = r.get("data") or {}
            return data
        raise SourceError("Shopify kept rejecting the request")

    @staticmethod
    def _refill_s(r: dict[str, Any], status: dict[str, Any]) -> float:
        need = float(((r.get("extensions") or {}).get("cost") or {}).get("requestedQueryCost") or 0)
        missing = need - float(status.get("currentlyAvailable", need))
        return min(missing / float(status.get("restoreRate") or 50), 30.0) if missing > 0 else 0.0


class _Refused(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


class QueryTooExpensive(SourceError):
    pass


def _error_code(raw: bytes) -> str:
    """Only the machine-readable code: error pages can echo request details."""
    try:
        code = json.loads(raw).get("error")
    except (ValueError, AttributeError):
        return ""
    return code if isinstance(code, str) and re.fullmatch(r"[a-z_]{1,60}", code) else ""
