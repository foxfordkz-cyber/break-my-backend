from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from ..problems import problem
from ..services import svc, who

router = APIRouter(prefix="/chaos", tags=["1 · Token-bucket rate limiter"])


@router.post(
    "/rate-limit",
    summary="Spend one token from your bucket",
    responses={429: {"description": "Bucket empty. See Retry-After."}},
)
async def rate_limit(request: Request) -> JSONResponse:
    s = svc(request)
    decision = s.limiter.hit(who(request).key)
    if not decision.allowed:
        return problem(
            429,
            "rate-limited",
            f"Bucket empty: {s.limiter.capacity} tokens, refills {s.limiter.refill_per_s:g} token/s. "
            f"Try again in {decision.retry_after_s} s.",
            request,
            headers=decision.headers(),
        )
    return JSONResponse(
        {
            "allowed": True,
            "remaining": decision.remaining,
            "capacity": decision.limit,
            "refill_per_s": s.limiter.refill_per_s,
            "reset_after_s": round(decision.reset_after_s, 2),
        },
        headers=decision.headers(),
    )
