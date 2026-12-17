from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse

from ..problems import problem
from ..services import svc, who

router = APIRouter(prefix="/chaos", tags=["5 · Live telemetry"])


def _circuit(request: Request, key: str) -> dict:
    breaker = svc(request).breakers.peek(key)
    if breaker is None:
        return {"state": "closed", "consecutive_failures": 0, "retry_after_s": 0}
    snap = breaker.snapshot()
    return {k: snap[k] for k in ("state", "consecutive_failures", "retry_after_s")}


@router.get(
    "/metrics/stream",
    summary="Server-Sent Events: request count, error rate, P95 latency, your circuit",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}, 429: {"description": "Too many open streams"}},
)
async def metrics_stream(
    request: Request,
    max_events: int | None = Query(None, ge=1, le=3600, description="Close after this many events"),
):
    s = svc(request)
    visitor = who(request)
    if s.streams_by_ip[visitor.ip_key] >= s.settings.streams_per_ip or s.metrics.active_streams >= s.settings.streams_total:
        return problem(429, "too-many-streams", "Too many open metric streams. Close one and retry.", request,
                       headers={"Retry-After": "5"})

    async def events():
        s.streams_by_ip[visitor.ip_key] += 1
        s.metrics.active_streams += 1
        deadline = s.clock.monotonic() + s.settings.stream_max_duration_s
        sent = 0
        try:
            yield "retry: 3000\n\n"
            while True:
                if await request.is_disconnected():
                    break
                snap = s.metrics.snapshot()
                snap["circuit"] = _circuit(request, visitor.key)
                snap["open_circuits"] = s.breakers.count_open()
                sent += 1
                yield f"id: {sent}\nevent: metrics\ndata: {json.dumps(snap, separators=(',', ':'))}\n\n"
                if max_events is not None and sent >= max_events:
                    break
                if s.clock.monotonic() >= deadline:
                    yield "event: bye\ndata: {\"reason\":\"max duration reached, reconnect\"}\n\n"
                    break
                await asyncio.sleep(s.settings.stream_interval_s)
        finally:
            s.streams_by_ip[visitor.ip_key] -= 1
            if s.streams_by_ip[visitor.ip_key] <= 0:
                s.streams_by_ip.pop(visitor.ip_key, None)
            s.metrics.active_streams -= 1

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/metrics", summary="One snapshot of the same numbers, as plain JSON")
async def metrics_snapshot(request: Request) -> dict:
    s = svc(request)
    snap = s.metrics.snapshot()
    snap["circuit"] = _circuit(request, who(request).key)
    snap["open_circuits"] = s.breakers.count_open()
    return snap
