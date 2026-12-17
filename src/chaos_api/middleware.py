"""Plain ASGI middleware (no BaseHTTPMiddleware, so SSE streams are untouched)."""

from __future__ import annotations

import re
import time
import uuid
from email.message import Message

from fastapi.responses import JSONResponse
from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import HTTPConnection
from starlette.types import ASGIApp, Message as ASGIMessage, Receive, Scope, Send

from .identity import visitor
from .problems import problem_body

PROBLEM_JSON = "application/problem+json"
_REQUEST_ID = re.compile(r"^[A-Za-z0-9._-]{8,64}$")
STREAM_PATH = "/chaos/metrics/stream"
UNMETERED = {STREAM_PATH, "/healthz"}


def _problem(status: int, slug: str, detail: str, scope: Scope, headers: dict[str, str] | None = None) -> JSONResponse:
    extra = {}
    rid = scope.get("state", {}).get("request_id")
    if rid:
        extra["request_id"] = rid
    return JSONResponse(
        problem_body(status, slug, detail, scope.get("path", ""), **extra),
        status_code=status,
        headers=headers,
        media_type=PROBLEM_JSON,
    )


class RequestContextMiddleware:
    """Request id, Server-Timing / X-Response-Time-Ms headers and metrics."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        state = scope.setdefault("state", {})
        incoming = Headers(scope=scope).get("x-request-id", "")
        state["request_id"] = incoming if _REQUEST_ID.fullmatch(incoming) else uuid.uuid4().hex
        state["timings"] = {}
        started = time.perf_counter()
        path = scope.get("path", "")
        metered = path not in UNMETERED and scope.get("method") != "OPTIONS"
        metrics = scope["app"].state.svc.metrics

        async def send_wrapper(message: ASGIMessage) -> None:
            if message["type"] == "http.response.start":
                elapsed_ms = (time.perf_counter() - started) * 1000
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = state["request_id"]
                parts = [f"{name};dur={dur:.1f}" for name, dur in state["timings"].items()]
                parts.append(f"app;dur={elapsed_ms:.1f}")
                headers["Server-Timing"] = ", ".join(parts)
                headers["X-Response-Time-Ms"] = f"{elapsed_ms:.1f}"
                if metered:
                    metrics.record(message["status"], elapsed_ms)
            await send(message)

        await self.app(scope, receive, send_wrapper)


JSON_BODY_PATHS = {"/chaos/pay", "/chaos/query", "/chaos/upstream"}


def _is_json(content_type: str) -> bool:
    if not content_type:
        return True  # a body with no Content-Type is tried as JSON, like FastAPI does
    msg = Message()
    msg["content-type"] = content_type
    if msg.get_content_maintype() != "application":
        return False
    sub = msg.get_content_subtype()
    return sub == "json" or sub.endswith("+json")


class BodyHygieneMiddleware:
    """413 for bodies over the limit, 415 for non-JSON bodies on JSON routes."""

    def __init__(self, app: ASGIApp, max_body_bytes: int) -> None:
        self.app = app
        self.max = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("method") not in {"POST", "PUT", "PATCH"}:
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        declared = headers.get("content-length")
        if declared and declared.isdigit() and int(declared) > self.max:
            await _problem(413, "body-too-large", f"Body limit is {self.max} bytes.", scope)(scope, receive, send)
            return

        chunks: list[bytes] = []
        size = 0
        more = True
        while more:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            size += len(chunk)
            if size > self.max:
                await _problem(413, "body-too-large", f"Body limit is {self.max} bytes.", scope)(scope, receive, send)
                return
            chunks.append(chunk)
            more = message.get("more_body", False)
        body = b"".join(chunks)

        if body and scope.get("path") in JSON_BODY_PATHS and not _is_json(headers.get("content-type", "")):
            await _problem(415, "unsupported-media-type", "Send the body as application/json.", scope)(scope, receive, send)
            return

        replayed = False

        async def replay() -> ASGIMessage:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": body, "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


class IpGuardMiddleware:
    """Per-IP token bucket over every /chaos route: protects the dyno, not the demo."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if (
            scope["type"] != "http"
            or not path.startswith("/chaos/")
            or path == STREAM_PATH
            or scope.get("method") == "OPTIONS"
        ):
            await self.app(scope, receive, send)
            return
        svc = scope["app"].state.svc

        who = visitor(HTTPConnection(scope), svc.settings)
        decision = svc.ip_guard.hit(who.ip_key)
        if not decision.allowed:
            headers = decision.headers() | {"X-RateLimit-Scope": "ip-guard"}
            await _problem(
                429,
                "ip-guard",
                "Too many requests from your IP across all endpoints. This limit protects the server itself.",
                scope,
                headers=headers,
            )(scope, receive, send)
            return
        await self.app(scope, receive, send)
