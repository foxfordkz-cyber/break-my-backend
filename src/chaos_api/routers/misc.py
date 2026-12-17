from __future__ import annotations

from fastapi import APIRouter, Request

from .. import __version__
from ..services import svc, who

router = APIRouter(tags=["Housekeeping"])


@router.get("/", summary="Service info")
async def root() -> dict:
    return {
        "service": "break-my-backend",
        "version": __version__,
        "docs": "/docs",
        "endpoints": {
            "rate_limit": "POST /chaos/rate-limit",
            "circuit_breaker": "POST /chaos/upstream",
            "idempotency": "POST /chaos/pay",
            "injection": "POST /chaos/query",
            "telemetry": "GET /chaos/metrics/stream",
        },
    }


@router.get("/healthz", summary="Liveness, also used to wake a sleeping free dyno")
async def healthz(request: Request) -> dict:
    return {"status": "ok", "uptime_s": svc(request).metrics.snapshot()["uptime_s"]}


@router.get("/chaos/whoami", summary="The IP and visitor id the service sees for you")
async def whoami(request: Request) -> dict:
    v = who(request)
    return {"ip": v.ip, "session": v.session, "visitor_id": v.key}


@router.post("/chaos/reset", summary="Clear your bucket, breaker, idempotency keys and ledger")
async def reset(request: Request) -> dict:
    svc(request).reset_visitor(who(request).key)
    return {"reset": True}
