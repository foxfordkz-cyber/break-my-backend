"""HTTP layer. `uvicorn chaos_api.main:app` runs it; tests call create_app() with a fake clock."""

import asyncio
import hashlib
import ipaddress
import json
import math
import os
import sqlite3
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from opentelemetry import trace
from prometheus_client import CONTENT_TYPE_PLAIN_0_0_4, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from starlette.types import Receive, Scope, Send

from .breaker import CircuitBreaker, CircuitOpen
from .idempotency import IdempotencyStore, KeyReused, TooManyKeys
from .observability import Metrics, Observe
from .ratelimit import RateLimiter
from .security import Guard
from .state import Breaker, Limiter, Store
from .tracing import TraceRequests, make_tracer_provider

if TYPE_CHECKING:
    from redis.asyncio import Redis

PORTFOLIO_ORIGIN = "https://foxfordkz-cyber.github.io"
LOCALHOST_ORIGIN = r"http://localhost(:\d+)?"  # Starlette full-matches this regex
JSON_PATHS = frozenset({"/chaos/upstream", "/chaos/pay", "/chaos/query"})  # take a JSON body
SQLITE_MAX_INT = 2**63 - 1  # a bigger bound parameter is an OverflowError

PRODUCTS = [
    ("USB-C cable", 1990),
    ("Mechanical keyboard", 32900),
    ("Wireless headphones", 18990),
    ("Power bank", 12490),
    ("Thermos", 7490),
    ("Desk lamp", 11990),
]


@dataclass(frozen=True)
class Settings:
    rate_capacity: int = 5
    rate_refill_per_s: float = 1.0
    max_rate_keys: int = 10_000
    breaker_failure_threshold: int = 3
    breaker_cooldown_s: float = 10.0
    idempotency_ttl_s: float = 3600.0
    max_idempotency_keys: int = 10_000
    max_idempotency_keys_per_client: int = 50
    max_streams: int = 20
    stream_ttl_s: float = 60.0
    stream_interval_s: float = 1.0
    stream_write_grace_s: float = 5.0  # for the last events of a stream whose client reads slowly
    upstream_timeout_s: float = 2.0
    # Set TRUST_PROXY=1 only behind a proxy that appends the client IP to X-Forwarded-For.
    trust_proxy: bool = field(default_factory=lambda: os.getenv("TRUST_PROXY") == "1")
    # A header that holds only the visitor's address. Use it when the proxy in front always sets
    # it and a visitor can't. Render sets RENDER and sits behind Cloudflare, which refuses a
    # request that already carries CF-Connecting-IP. There X-Forwarded-For ends with an
    # internal address that changes between requests.
    client_ip_header: str = field(
        default_factory=lambda: os.getenv(
            "CLIENT_IP_HEADER", "CF-Connecting-IP" if os.getenv("RENDER") else ""
        )
    )
    # DEBUG_CLIENT_IP=1 adds GET /debug/client-ip for checking the proxy once after a deploy.
    debug_client_ip: bool = field(default_factory=lambda: os.getenv("DEBUG_CLIENT_IP") == "1")
    # The largest real body is under 200 bytes; anything far bigger is an attack or a bug.
    max_body_bytes: int = 8192
    # And it has to arrive in this time, so nobody can hold a request open by not finishing it.
    max_body_s: float = 10.0
    # none (default), console or otlp; see tracing.py.
    traces_exporter: str = field(default_factory=lambda: os.getenv("OTEL_TRACES_EXPORTER", "none"))
    # memory (default): one process, one worker. redis: state shared by every worker.
    state_backend: str = field(default_factory=lambda: os.getenv("STATE_BACKEND", "memory"))
    redis_url: str = field(
        default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0")
    )
    # Every instance that should share state uses the same prefix; tests use a fresh one each.
    redis_prefix: str = field(default_factory=lambda: os.getenv("REDIS_PREFIX", "bmb:"))


class UpstreamFailed(Exception):
    pass


class UpstreamRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fail: bool = False


class Payment(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount: int = Field(gt=0, le=1_000_000)
    currency: str = Field(pattern=r"^(KZT|USD|EUR)$")


class ProductQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=100)
    min_price: int = Field(default=0, ge=0, le=SQLITE_MAX_INT)
    max_price: int = Field(default=1_000_000, ge=0, le=SQLITE_MAX_INT)
    limit: int = Field(default=10, ge=1, le=50)


@dataclass
class Chaos:
    """State of one app instance. Buckets, keys and the breaker live in memory or in Redis;
    the payment counter, SSE slots and metrics are always per process."""

    settings: Settings
    clock: Callable[[], float]
    stream_clock: Callable[[], float]
    limiter: Limiter
    breaker: Breaker
    payments: Store
    db: sqlite3.Connection
    metrics: Metrics = field(default_factory=Metrics)
    payments_executed: int = 0
    streams: dict[str, float] = field(default_factory=dict)  # stream id -> deadline

    async def snapshot(self) -> dict[str, Any]:
        return {
            "rate_limit_keys": await self.limiter.size(),
            "idempotency_keys": await self.payments.size(),
            "payments_executed": self.payments_executed,
            "breaker_state": await self.breaker.current_state(),
            "open_streams": len(self.streams),
        }


class SlotStreamingResponse(StreamingResponse):
    """A stream that frees its slot when the response ends, however it ends.

    The generator's own `finally` is not enough: if the client is gone while the headers
    are being written, the generator never starts and its `finally` never runs; if the
    client is gone while an event is being written, the suspended generator is closed only
    whenever the garbage collector finds it. Either way the slot stayed taken.

    `max_s` ends a stream that can't end itself: the generator looks at its deadline only between
    two writes, and a write to a client that stays connected but reads nothing never completes.
    """

    def __init__(
        self,
        events: AsyncGenerator[str, None],
        release: Callable[[], None],
        max_s: float,
        **kwargs: Any,
    ) -> None:
        super().__init__(events, **kwargs)
        self.events = events
        self.release = release
        self.max_s = max_s

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        limit = asyncio.timeout(self.max_s)
        try:
            async with limit:
                await super().__call__(scope, receive, send)
        except TimeoutError:
            if not limit.expired():
                raise
            # Nobody reads, so there is nobody to tell. The rest is up to the server.
        finally:
            self.release()
            await self.events.aclose()  # run the generator's cleanup now, not at GC


def open_catalog() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT NOT NULL, price INTEGER)")
    db.executemany("INSERT INTO products (name, price) VALUES (?, ?)", PRODUCTS)
    db.execute("PRAGMA query_only = ON")  # second line of defence: writes now fail
    return db


def _parse_ip(raw: str) -> str | None:
    text = raw.strip()
    if not text:
        return None
    try:
        addr = ipaddress.ip_address(text)
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return addr.compressed


def client_ip(request: Request, s: Settings) -> str:
    if s.client_ip_header:
        values = request.headers.getlist(s.client_ip_header)
        if len(values) == 1 and (parsed := _parse_ip(values[0])) is not None:
            return parsed
        # Any other address here can be the proxy's own and change between requests, which would
        # charge one payment more than once. An error is visible; a double charge is not.
        raise HTTPException(500, f"No valid {s.client_ip_header} header from the proxy")
    if s.trust_proxy and (forwarded := request.headers.getlist("x-forwarded-for")):
        # The proxy appends the address it saw, so the last entry of the last header can't be
        # forged. Ignore malformed values so a visitor cannot invent an arbitrary bucket key.
        last = forwarded[-1].split(",")[-1]
        if (parsed := _parse_ip(last)) is not None:
            return parsed
    peer = request.client.host if request.client else "unknown"
    return _parse_ip(peer) or peer


def visitor_key(ip: str) -> str:
    """One visitor for the rate limit and for payments: an IPv4 address or an IPv6 /64 network.

    An IPv6 visitor gets at least a whole /64. By full address it could fill the payment store
    alone, and its own retry from a new temporary address would be charged again.
    """
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return ip
    if isinstance(addr, ipaddress.IPv6Address):
        return str(ipaddress.IPv6Network((addr, 64), strict=False))
    return addr.compressed


async def simulated_upstream(fail: bool, tracer: trace.Tracer) -> None:
    # The span records UpstreamFailed and marks itself as an error when it is raised.
    with tracer.start_as_current_span("upstream.call", kind=trace.SpanKind.CLIENT) as span:
        span.set_attribute("upstream.fail", fail)
        if fail:
            raise UpstreamFailed


def memory_state(s: Settings, clock: Callable[[], float]) -> tuple[Limiter, Breaker, Store]:
    return (
        RateLimiter(s.rate_capacity, s.rate_refill_per_s, s.max_rate_keys, clock),
        CircuitBreaker(s.breaker_failure_threshold, s.breaker_cooldown_s, clock),
        IdempotencyStore(
            s.idempotency_ttl_s, s.max_idempotency_keys, s.max_idempotency_keys_per_client, clock
        ),
    )


def redis_state(
    s: Settings, clock: Callable[[], float]
) -> tuple["Redis", tuple[Limiter, Breaker, Store]]:
    # Imported here so the default path never loads redis-py.
    from redis.asyncio import BlockingConnectionPool, Redis

    from .redis_state import RedisCircuitBreaker, RedisIdempotencyStore, RedisRateLimiter

    # A full pool waits for a free connection instead of failing the request;
    # redis-py's default pool raises once 100 connections are in use.
    pool = BlockingConnectionPool.from_url(
        s.redis_url, max_connections=50, timeout=5, decode_responses=True
    )
    redis, p = Redis(connection_pool=pool), s.redis_prefix
    return redis, (
        RedisRateLimiter(redis, p, s.rate_capacity, s.rate_refill_per_s, s.max_rate_keys, clock),
        RedisCircuitBreaker(redis, p, s.breaker_failure_threshold, s.breaker_cooldown_s, clock),
        RedisIdempotencyStore(
            redis,
            p,
            s.idempotency_ttl_s,
            s.max_idempotency_keys,
            s.max_idempotency_keys_per_client,
            clock,
        ),
    )


def create_app(
    settings: Settings | None = None,
    clock: Callable[[], float] | None = None,
    tracer_provider: trace.TracerProvider | None = None,
) -> FastAPI:
    s = settings or Settings()
    provider = tracer_provider or make_tracer_provider(s.traces_exporter)
    tracer = provider.get_tracer("chaos_api")
    redis: Redis | None = None
    # SSE slots are per process with either backend, so their clock is never shared and a
    # wall-clock step can't stretch a stream past its TTL.
    stream_clock = clock or time.monotonic
    if s.state_backend == "memory":
        # monotonic can't jump with the wall clock, but it only means something in one process.
        clock = clock or time.monotonic
        limiter, breaker, payments = memory_state(s, clock)
    elif s.state_backend == "redis":
        # Times are shared between processes and hosts, so they must be wall-clock time.
        clock = clock or time.time
        redis, (limiter, breaker, payments) = redis_state(s, clock)
    else:
        raise ValueError(f"STATE_BACKEND must be memory or redis, not {s.state_backend!r}")
    chaos = Chaos(s, clock, stream_clock, limiter, breaker, payments, open_catalog())

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        await payments.drain()  # a charge whose request is gone still has to save its result
        shutdown = getattr(provider, "shutdown", None)  # only the SDK's provider has one
        if shutdown is not None:
            shutdown()  # sends the spans still waiting in the batch
        if redis is not None:
            await redis.aclose()

    app = FastAPI(title="Break My Backend", lifespan=lifespan)
    app.state.chaos = chaos
    app.state.redis = redis
    # Innermost, so CORS headers still reach a browser that gets a 413 or 415.
    app.add_middleware(
        Guard,
        max_body_bytes=s.max_body_bytes,
        max_body_s=s.max_body_s,
        json_paths=JSON_PATHS,
        behind_proxy=s.trust_proxy or bool(s.client_ip_header),
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[PORTFOLIO_ORIGIN],
        allow_origin_regex=LOCALHOST_ORIGIN,
        allow_methods=["GET", "POST"],
        allow_headers=["Content-Type", "Idempotency-Key", "X-Request-ID"],
        expose_headers=[
            "X-RateLimit-Remaining",
            "Retry-After",
            "Idempotent-Replayed",
            "X-Request-ID",
        ],
    )
    if not isinstance(provider, trace.NoOpTracerProvider):
        app.add_middleware(TraceRequests, tracer=tracer)
    app.add_middleware(Observe, metrics=chaos.metrics)  # added last, so it wraps CORS too

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> Response:
        try:
            return await request_validation_exception_handler(request, exc)
        except (ValueError, RecursionError):
            # FastAPI's 422 repeats the input, but json.loads accepts more than JSONResponse can
            # write: NaN, Infinity, half a surrogate pair, a thousand nested lists. Leave the
            # input out then; json.dumps writes ASCII only, so any key name in `loc` is safe.
            errors = [{k: e[k] for k in ("type", "loc", "msg")} for e in exc.errors()]
            return Response(
                json.dumps({"detail": errors}), status_code=422, media_type="application/json"
            )

    # Every handler is `async def` on purpose: they run on the event loop thread, so the
    # plain dicts in `chaos` are never touched by two threads at once.

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        # Gauges that mirror current state are read at scrape time instead of on every change.
        chaos.metrics.breaker_state.state(await chaos.breaker.current_state())
        chaos.metrics.active_streams.set(len(chaos.streams))
        return Response(
            generate_latest(chaos.metrics.registry), media_type=CONTENT_TYPE_PLAIN_0_0_4
        )

    if s.debug_client_ip:

        @app.get("/debug/client-ip")
        async def debug_client_ip(request: Request) -> dict[str, str | bool | None]:
            try:
                used = client_ip(request, s)
            except HTTPException:
                used = None  # still show the rest: this endpoint is for finding out why
            return {
                "x_forwarded_for": ", ".join(request.headers.getlist("x-forwarded-for")) or None,
                "peer": request.client.host if request.client else None,
                "client_ip": used,
                "trust_proxy": s.trust_proxy,
            }

    @app.post("/chaos/rate-limit")
    async def rate_limit(request: Request) -> JSONResponse:
        ip = client_ip(request, s)
        decision = await chaos.limiter.hit(visitor_key(ip))
        trace.get_current_span().set_attribute("chaos.rate_limit.allowed", decision.allowed)
        headers = {"X-RateLimit-Remaining": str(decision.remaining)}
        if not decision.allowed:
            chaos.metrics.rate_limit_rejections.inc()
            headers["Retry-After"] = str(decision.retry_after_s)
            return JSONResponse({"detail": "Too many requests"}, status_code=429, headers=headers)
        return JSONResponse(
            {"client_ip": ip, "remaining": decision.remaining, "capacity": s.rate_capacity},
            headers=headers,
        )

    async def breaker_snapshot() -> dict[str, Any]:
        # The span gets the state the caller is shown. Reading it again could differ, because
        # another worker may move a shared breaker, and would cost a second Redis round trip.
        snapshot = await chaos.breaker.snapshot()
        trace.get_current_span().set_attribute("chaos.breaker.state", snapshot["state"])
        return snapshot

    @app.post("/chaos/upstream")
    async def upstream(body: UpstreamRequest) -> JSONResponse:
        async def timed_upstream() -> None:
            # A call that outlives the timeout is cancelled and counts as a breaker failure,
            # even if the upstream catches cancellation and answers late.
            async with asyncio.timeout(s.upstream_timeout_s) as cm:
                await simulated_upstream(body.fail, tracer)
            if cm.expired():
                raise TimeoutError

        try:
            await chaos.breaker.call(timed_upstream)
        except CircuitOpen as exc:
            return JSONResponse(
                {
                    "detail": "Circuit open, upstream not called",
                    "breaker": await breaker_snapshot(),
                },
                status_code=503,
                headers={"Retry-After": str(exc.retry_after_s)},
            )
        except UpstreamFailed:
            return JSONResponse(
                {"detail": "Upstream failed", "breaker": await breaker_snapshot()},
                status_code=502,
            )
        except TimeoutError:
            return JSONResponse(
                {"detail": "Upstream timed out", "breaker": await breaker_snapshot()},
                status_code=504,
            )
        return JSONResponse({"upstream": "ok", "breaker": await breaker_snapshot()})

    @app.post("/chaos/pay", status_code=201)
    async def pay(
        request: Request,
        payment: Payment,
        idempotency_key: Annotated[str, Header(min_length=8, max_length=64)],
    ) -> JSONResponse:
        client = visitor_key(client_ip(request, s))
        fingerprint = hashlib.sha256(payment.model_dump_json().encode()).hexdigest()

        async def charge() -> dict[str, Any]:
            # One span per real charge: a replay answers from the store and has none.
            with tracer.start_as_current_span("payment.charge", kind=trace.SpanKind.CLIENT):
                await asyncio.sleep(0)  # a real charge awaits a payment provider here
                chaos.payments_executed += 1
                return {"payment_id": uuid.uuid4().hex, **payment.model_dump()}

        try:
            body, replayed = await chaos.payments.run(client, idempotency_key, fingerprint, charge)
        except KeyReused:
            chaos.metrics.idempotency_conflicts.inc()
            return JSONResponse(
                {"detail": "Idempotency-Key already used with a different payload"},
                status_code=409,
            )
        except TooManyKeys:
            return JSONResponse(
                {"detail": "Too many open Idempotency-Keys; they expire after 1 h"},
                status_code=429,
            )
        if replayed:
            chaos.metrics.idempotency_replays.inc()
        trace.get_current_span().set_attribute("chaos.idempotency.replayed", replayed)
        return JSONResponse(
            {**body, "replayed": replayed},
            status_code=200 if replayed else 201,
            headers={"Idempotent-Replayed": "true" if replayed else "false"},
        )

    @app.post("/chaos/query")
    async def query(q: ProductQuery) -> JSONResponse:
        if q.min_price > q.max_price:
            return JSONResponse({"detail": "min_price is above max_price"}, status_code=400)
        # Values only ever travel as bound parameters; the SQL text is a constant.
        sql = (
            "SELECT id, name, price FROM products"
            " WHERE instr(lower(name), lower(?)) > 0 AND price BETWEEN ? AND ?"
            " ORDER BY id LIMIT ?"
        )
        params = [q.name, q.min_price, q.max_price, q.limit]
        rows = chaos.db.execute(sql, params).fetchall()
        return JSONResponse(
            {
                "sql": sql,
                "params": params,
                "rows": [{"id": r[0], "name": r[1], "price": r[2]} for r in rows],
            }
        )

    @app.get("/chaos/metrics/stream", response_model=None)
    async def metrics_stream() -> JSONResponse | StreamingResponse:
        now = chaos.stream_clock()
        # Drop slots past their deadline, so a stream whose cleanup never ran can't
        # hold a slot for longer than one TTL.
        chaos.streams = {sid: end for sid, end in chaos.streams.items() if end > now}
        if len(chaos.streams) >= s.max_streams:
            retry = math.ceil(min(chaos.streams.values()) - now)
            return JSONResponse(
                {"detail": "Too many open streams"},
                status_code=503,
                headers={"Retry-After": str(retry)},
            )
        stream_id = uuid.uuid4().hex
        deadline = now + s.stream_ttl_s
        chaos.streams[stream_id] = deadline

        def release() -> None:
            chaos.streams.pop(stream_id, None)  # idempotent: TTL and disconnect may both call it

        async def events() -> AsyncGenerator[str, None]:
            try:
                while chaos.stream_clock() < deadline:
                    yield f"event: metrics\ndata: {json.dumps(await chaos.snapshot())}\n\n"
                    await asyncio.sleep(s.stream_interval_s)
                yield 'event: bye\ndata: {"reason": "ttl"}\n\n'
            finally:
                release()

        return SlotStreamingResponse(
            events(),
            release,
            max_s=s.stream_ttl_s + s.stream_interval_s + s.stream_write_grace_s,
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache"},
        )

    return app


app = create_app()
