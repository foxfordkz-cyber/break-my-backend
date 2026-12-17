"""App factory. `uvicorn chaos_api.main:app` runs the service."""

from __future__ import annotations

import random
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import __version__
from .clock import Clock
from .config import Settings
from .middleware import BodyHygieneMiddleware, IpGuardMiddleware, RequestContextMiddleware
from .problems import http_exception_handler, validation_handler
from .routers import metrics, misc, pay, query, ratelimit, upstream
from .services import Services

EXPOSED_HEADERS = [
    "X-Request-ID",
    "Server-Timing",
    "X-Response-Time-Ms",
    "X-RateLimit-Limit",
    "X-RateLimit-Remaining",
    "X-RateLimit-Reset",
    "X-RateLimit-Scope",
    "Retry-After",
    "X-Circuit-State",
    "Idempotency-Replayed",
]

DESCRIPTION = """
A small service whose only job is to be attacked. Each `/chaos/*` route is a
real defence: token-bucket rate limiting, a circuit breaker, idempotency keys
with async locks, strict validation with bound SQL parameters, and a live SSE
telemetry stream. Errors are `application/problem+json`.
"""


def create_app(settings: Settings | None = None, clock: Clock | None = None, seed: int | None = None) -> FastAPI:
    settings = settings or Settings()
    services = Services(settings=settings, clock=clock or Clock(), rng=random.Random(seed))

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        services.catalog.close()

    app = FastAPI(title="Break My Backend", version=__version__, description=DESCRIPTION, lifespan=lifespan)
    app.state.svc = services

    for router in (misc.router, ratelimit.router, upstream.router, pay.router, query.router, metrics.router):
        app.include_router(router)

    app.add_exception_handler(RequestValidationError, validation_handler)
    app.add_exception_handler(StarletteHTTPException, http_exception_handler)

    # Last added runs first: CORS -> context/metrics -> body hygiene -> IP guard -> routes.
    app.add_middleware(IpGuardMiddleware)
    app.add_middleware(BodyHygieneMiddleware, max_body_bytes=settings.max_body_bytes)
    app.add_middleware(RequestContextMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.allowed_origins),
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Content-Type", "Idempotency-Key", "X-Chaos-Session", "X-Request-ID"],
        expose_headers=EXPOSED_HEADERS,
        max_age=600,
    )
    return app


app = create_app()
