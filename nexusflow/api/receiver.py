"""The public webhook receiver: signed webhooks in, nothing else out.

Expose this port through a tunnel, never the API's: it has no login, no dashboard, no documentation and no read
endpoint, and it refuses every request without a valid signature.

    python -m nexusflow.stack up webhook-receiver      (or: uvicorn nexusflow.api.receiver:app --port 18010)
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from nexusflow.api import db
from nexusflow.api.routes.ingest import webhook_router
from nexusflow.api.security import RateLimiter, ensure_schema

PER_MINUTE = 1200
_limiter = RateLimiter()


@asynccontextmanager
async def lifespan(app: FastAPI):
    with db.pool().connection() as conn:
        ensure_schema(conn)  # rejected requests are audited
    yield
    db.pool().close()
    db.pool.cache_clear()


app = FastAPI(title="NexusFlow webhooks", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
app.include_router(webhook_router)


@app.middleware("http")
async def limit(request: Request, call_next):
    # Behind a tunnel every request has the same client address, so there is one budget for all.
    retry = _limiter.check("webhooks", PER_MINUTE)
    if retry is not None:
        return JSONResponse({"detail": "too many requests"}, 429, headers={"Retry-After": str(int(retry) + 1)})
    return await call_next(request)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
