"""Prometheus metrics and one JSON access-log line per request."""

import json
import logging
import re
import sys
import time
import uuid

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram
from prometheus_client import Enum as StateMetric
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from .breaker import State

REQUEST_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")  # anything else is replaced, not logged

access_log = logging.getLogger("chaos_api.access")
access_log.setLevel(logging.INFO)
access_log.addHandler(logging.StreamHandler(sys.stdout))  # each message is already JSON


class Metrics:
    """One registry per app, so every test app starts from zero.

    Labels are only route templates and status codes: both are fixed sets, so a client
    can't create new time series. Client IPs and Idempotency-Keys never become labels.
    """

    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        r = self.registry
        self.requests = Histogram(
            "http_request_duration_seconds",
            "Request latency; its _count is the request count",
            ["route", "status"],
            registry=r,
        )
        self.breaker_state = StateMetric(
            "chaos_breaker_state", "Circuit breaker state", states=list(State), registry=r
        )
        self.idempotency_replays = Counter(
            "chaos_idempotency_replays", "Payments answered from the store", registry=r
        )
        self.idempotency_conflicts = Counter(
            "chaos_idempotency_conflicts", "Key reused with a different payload", registry=r
        )
        self.active_streams = Gauge("chaos_active_streams", "Open SSE streams", registry=r)
        self.rate_limit_rejections = Counter(
            "chaos_rate_limit_rejections", "Requests rejected with 429", registry=r
        )


class Observe:
    """Pure ASGI middleware: request id, latency histogram and the access log line.

    Latency runs until the response is fully sent, so for the SSE route it is the
    stream's lifetime.
    """

    def __init__(self, app: ASGIApp, metrics: Metrics) -> None:
        self.app = app
        self.metrics = metrics

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        start = time.perf_counter()
        incoming = dict(scope["headers"]).get(b"x-request-id", b"").decode("latin-1")
        request_id = incoming if REQUEST_ID.fullmatch(incoming) else uuid.uuid4().hex
        status = 500  # stays 500 if the app raises before it starts a response

        async def send_with_id(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message["headers"] = [*message["headers"], (b"x-request-id", request_id.encode())]
            await send(message)

        try:
            await self.app(scope, receive, send_with_id)
        finally:
            latency = time.perf_counter() - start
            # The router stores the matched route in the shared scope; unknown paths have none.
            route_obj = scope.get("route")
            route = getattr(route_obj, "path", "unmatched")
            self.metrics.requests.labels(route, str(status)).observe(latency)
            access_log.info(
                json.dumps(
                    {
                        "request_id": request_id,
                        "method": scope["method"],
                        "path": scope["path"],
                        "route": route,
                        "status": status,
                        "latency_ms": round(latency * 1000, 2),
                    }
                )
            )
