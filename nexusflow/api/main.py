"""NexusFlow API: analytics, predictions, model registry, monitoring and a live WebSocket feed.

    python -m nexusflow.stack up app      (or: uvicorn nexusflow.api.main:app --port 18000)

Interactive docs at /docs. The built dashboard (frontend/dist) is served from / when present.
Every /api route requires a bearer token (see nexusflow.api.security); /health stays public for probes.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import time
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg_pool import PoolTimeout

from nexusflow.api import db, sessions
from nexusflow.api.live import feed
from nexusflow.api.metrics import HTTP_LATENCY, HTTP_REQUESTS, REGISTRY, route_template
from nexusflow.api.routes import analytics, auth, ingest, ml, monitoring, shopify
from nexusflow.api.security import Principal, audit, ensure_active, limiter, rate_limit_key, require
from nexusflow.config import ROOT, get_settings
from nexusflow.monitoring.drift import models as served_models

log = logging.getLogger("nexusflow.api")
DIST = ROOT / "frontend" / "dist"


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        with db.pool().connection() as conn:  # monitoring, audit and user tables
            from nexusflow.api.security import ensure_schema as ensure_auth_schema
            from nexusflow.monitoring.drift import ensure_schema

            ensure_schema(conn)
            ensure_auth_schema(conn)
    except (psycopg.OperationalError, PoolTimeout) as exc:  # start anyway; /health reports it
        log.warning("database unavailable at startup: %s", exc)
    if get_settings().live_feed_enabled:
        feed.start()
    yield
    feed.stop()
    db.pool().close()
    db.pool.cache_clear()  # a later app start (tests, reloads) must get a fresh pool, not this closed one


app = FastAPI(
    title="NexusFlow API",
    version="1.0.0",
    lifespan=lifespan,
    description="Real-time e-commerce analytics, ML predictions and platform monitoring.",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=get_settings().cors_origins,
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type"],
)

STATE_CHANGING = {"POST", "PUT", "PATCH", "DELETE"}
NOT_AUDITED = (
    "/api/v1/auth/login",
    "/api/v1/predict/",
    "/api/v1/ingest/",
)  # login audits itself; predictions are logged elsewhere
CSP = (
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
    "connect-src 'self' ws: wss:; frame-ancestors 'none'; base-uri 'self'"
)


@app.middleware("http")
async def guard(request: Request, call_next):
    """Rate limiting, security headers and audit logging of state-changing requests."""
    path = request.url.path
    started = time.perf_counter()
    if path.startswith("/api/"):
        key, limit = rate_limit_key(request)
        retry = await run_in_threadpool(limiter.check, key, limit)
        if retry is not None:
            audit(None, "rate_limited", request, 429, {"bucket": key.split(":")[0]})
            return JSONResponse(
                status_code=429, content={"detail": "rate limit exceeded"}, headers={"Retry-After": str(int(retry) + 1)}
            )
    response = await call_next(request)
    if path != "/metrics":  # do not measure the scrapes themselves
        route = route_template(request)
        HTTP_REQUESTS.labels(request.method, route, str(response.status_code)).inc()
        HTTP_LATENCY.labels(request.method, route).observe(time.perf_counter() - started)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    if not path.startswith(("/docs", "/redoc", "/openapi.json")):  # Swagger UI loads its assets from a CDN
        response.headers["Content-Security-Policy"] = CSP
    if request.method in STATE_CHANGING and path.startswith("/api/") and not path.startswith(NOT_AUDITED):
        audit(getattr(request.state, "principal", None), "request", request, response.status_code)
    return response


@app.exception_handler(psycopg.OperationalError)
@app.exception_handler(PoolTimeout)
async def database_unavailable(request: Request, exc: Exception) -> JSONResponse:
    """PostgreSQL down or unreachable: a clear 503 instead of a stack trace; endpoints recover on their own."""
    log.warning("database unavailable for %s: %s", request.url.path, exc)
    return JSONResponse(status_code=503, content={"detail": "warehouse database unavailable; retry shortly"})


app.include_router(auth.router)
app.include_router(analytics.router)
app.include_router(ml.router)
app.include_router(monitoring.router)
app.include_router(ingest.router)
app.include_router(ingest.webhook_router)
app.include_router(shopify.router)


@app.get("/health", tags=["system"])
def health() -> dict[str, Any]:
    checks: dict[str, Any] = {}
    try:
        db.one("SELECT 1")
        checks["postgres"] = "ok"
    except Exception as exc:
        checks["postgres"] = f"error: {exc}"
    checks["kafka_live_feed"] = "ok" if feed.healthy else f"disconnected: {feed.last_error}"
    for name in served_models(get_settings()):
        if checks["postgres"] != "ok":  # the registry lives on the same server; do not wait on its retries
            checks[name] = "unavailable: database down"
            continue
        try:
            from nexusflow.monitoring.registry import champion_version

            checks[name] = f"champion v{champion_version(name).version}"
        except Exception as exc:
            checks[name] = f"unavailable: {exc}"
    checks["source"] = source_health(checks["postgres"] == "ok")
    status = "ok" if checks["postgres"] == "ok" else "degraded"
    return {"status": status, "checks": checks}


def source_health(database_up: bool) -> str:
    if not database_up:
        return "unknown: database down"
    current = ingest.sources()
    if current["mode"] != "live":
        return f"DATA_MODE={current['mode']}: no live source"
    row = current["current"]
    if row is None:
        return f"{current['configured_source']}: never connected"
    state = str(row["indicator"]).lower()
    return state if state == "live" else f"{state}: {row['last_error'] or row['status']}"


@app.get("/metrics", include_in_schema=False)
def metrics(request: Request) -> Response:
    """Prometheus metrics. Unauthenticated (scrapers do not log in) but only for allowed client addresses."""
    client = request.client.host if request.client else ""
    if client not in get_settings().metrics_allowed_clients:
        raise HTTPException(403, "metrics are only served to allowed scrapers")
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/v1/system/services", tags=["system"], dependencies=[Depends(require("read"))])
def services() -> list[dict[str, Any]]:
    from nexusflow.stack import GROUPS, SERVICES

    s = get_settings()
    optional = set(GROUPS["distributed"])  # the distributed profile is started only on demand
    out = []
    for name, svc in SERVICES.items():
        proc = svc.process(s) if name != "postgres" else None
        rss = None
        if proc:
            try:
                rss = round(sum(p.memory_info().rss for p in [proc, *proc.children(recursive=True)]) / 2**20)
            except Exception:
                rss = None
        out.append(
            {
                "service": name,
                "running": svc.running(s),
                "port": svc.port,
                "memory_mb": rss,
                "optional": name in optional,
            }
        )
    return out


@app.get("/api/v1/realtime", tags=["realtime"], dependencies=[Depends(require("read"))])
def realtime() -> dict[str, Any]:
    return feed.snapshot()


@app.websocket("/ws/live")
async def live(ws: WebSocket) -> None:
    """Pushes the live snapshot every 2 seconds. Needs a single-use ticket from ``POST /api/v1/auth/ws-ticket``;
    a token in the address would end up in access logs. Closes when the session ends."""
    try:
        claims = await run_in_threadpool(sessions.redeem_ticket, ws.query_params.get("ticket", ""))
        if claims is None:
            raise HTTPException(401, "no valid ticket")
        principal = await run_in_threadpool(ensure_active, Principal(**claims))
    except HTTPException:
        await ws.close(code=4401, reason="authentication required")
        return
    if not principal.can("read"):
        await ws.close(code=4403, reason="forbidden")
        return
    await ws.accept()
    try:
        for tick in itertools.count(1):
            if tick % 15 == 0:
                await run_in_threadpool(ensure_active, principal)
            await ws.send_json({"type": "snapshot", "sent_at": time.time(), "data": feed.snapshot()})
            await asyncio.sleep(2)
    except HTTPException:
        await ws.close(code=4401, reason="session ended")
    except (WebSocketDisconnect, RuntimeError):
        return


if DIST.is_dir():
    app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")

    @app.get("/{path:path}", include_in_schema=False)
    def spa(path: str) -> FileResponse:
        target = DIST / path
        return FileResponse(target if path and target.is_file() else DIST / "index.html")
