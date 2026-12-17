from __future__ import annotations

import asyncio
import time

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from ..breaker import CircuitOpenError, State, UpstreamError
from ..problems import problem
from ..services import add_timing, svc, who

router = APIRouter(prefix="/chaos", tags=["2 · Circuit breaker"])


class UpstreamChaos(BaseModel):
    """Knobs for the simulated upstream. Omit the body to use the defaults."""

    model_config = ConfigDict(strict=True, extra="forbid")

    failure_rate: float = Field(0.5, ge=0, le=1, description="Chance that the upstream fails")
    latency_ms: int = Field(80, ge=0, le=3000, description="Upstream latency; over 1000 ms is a timeout")


@router.post(
    "/upstream",
    summary="Call a flaky upstream through a circuit breaker",
    responses={
        502: {"description": "Upstream failed"},
        503: {"description": "Circuit open, failing fast"},
        504: {"description": "Upstream timed out"},
    },
)
async def call_upstream(request: Request, chaos: UpstreamChaos | None = None) -> JSONResponse:
    s = svc(request)
    knobs = chaos or UpstreamChaos()
    breaker = s.breakers.get(who(request).key)

    def headers() -> dict[str, str]:
        h = {"X-Circuit-State": breaker.state.value}
        if breaker.state is State.OPEN:
            h["Retry-After"] = str(breaker.retry_after_s())
        return h

    started = time.perf_counter()
    try:
        await breaker.call(
            lambda: asyncio.wait_for(
                s.upstream.call(knobs.failure_rate, knobs.latency_ms), s.settings.upstream_timeout_s
            )
        )
    except CircuitOpenError as exc:
        busy = exc.state is State.HALF_OPEN
        return problem(
            503,
            "circuit-half-open-busy" if busy else "circuit-open",
            "A recovery probe is already in flight; only one is allowed."
            if busy
            else f"Circuit is open after repeated failures. Upstream not called. Retry in {exc.retry_after_s} s.",
            request,
            headers={"X-Circuit-State": exc.state.value, "Retry-After": str(exc.retry_after_s)},
            circuit=breaker.snapshot(),
        )
    except TimeoutError:
        add_timing(request, "upstream", (time.perf_counter() - started) * 1000)
        return problem(
            504,
            "upstream-timeout",
            f"Upstream did not answer within {s.settings.upstream_timeout_s:g} s.",
            request,
            headers=headers(),
            circuit=breaker.snapshot(),
        )
    except UpstreamError:
        add_timing(request, "upstream", (time.perf_counter() - started) * 1000)
        return problem(
            502,
            "upstream-failed",
            "Upstream returned an error.",
            request,
            headers=headers(),
            circuit=breaker.snapshot(),
        )
    latency = (time.perf_counter() - started) * 1000
    add_timing(request, "upstream", latency)
    return JSONResponse(
        {"upstream": {"ok": True, "latency_ms": round(latency, 1)}, "circuit": breaker.snapshot()},
        headers=headers(),
    )


@router.get("/upstream/state", summary="Read your breaker without calling the upstream")
async def upstream_state(request: Request) -> JSONResponse:
    breaker = svc(request).breakers.get(who(request).key)
    snap = breaker.snapshot()
    return JSONResponse(snap, headers={"X-Circuit-State": snap["state"]})
