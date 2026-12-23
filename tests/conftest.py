import os
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from opentelemetry.trace import TracerProvider
from redis.asyncio import Redis

from chaos_api.breaker import CircuitBreaker
from chaos_api.idempotency import IdempotencyStore
from chaos_api.main import Chaos, Settings, create_app
from chaos_api.ratelimit import RateLimiter
from chaos_api.redis_state import RedisCircuitBreaker, RedisIdempotencyStore, RedisRateLimiter
from chaos_api.state import Breaker, Limiter, Store

REDIS_URL = os.getenv("REDIS_URL", "")


class FakeClock:
    """Time moves only when a test says so. `step` makes every read advance time."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.step = 0.0

    def __call__(self) -> float:
        value = self.now
        self.now += self.step
        return value

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture(params=["memory", "redis"])
def backend(request: pytest.FixtureRequest) -> str:
    """Every test that builds an app or a state object runs once per backend."""
    if request.param == "redis" and not REDIS_URL:
        pytest.skip("set REDIS_URL to run the Redis backend tests")
    name: str = request.param
    return name


async def delete_prefix(redis: Redis, prefix: str) -> None:
    keys = [key async for key in redis.scan_iter(match=f"{prefix}*")]
    if keys:
        await redis.delete(*keys)


@pytest.fixture
async def redis_client(backend: str) -> AsyncIterator[Redis | None]:
    if backend != "redis":
        yield None
        return
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    prefixes.clear()
    yield redis
    for prefix in prefixes:
        await delete_prefix(redis, prefix)
    await redis.aclose()


prefixes: list[str] = []


def fresh_prefix() -> str:
    prefix = f"test:{uuid.uuid4().hex}:"  # each app or object gets keys nobody else uses
    prefixes.append(prefix)
    return prefix


@pytest.fixture
async def make_app(
    clock: FakeClock, backend: str, redis_client: Redis | None
) -> AsyncIterator[Callable[..., FastAPI]]:
    apps: list[FastAPI] = []

    def make(tracer_provider: TracerProvider | None = None, **overrides: Any) -> FastAPI:
        base = Settings(
            trust_proxy=False,
            stream_interval_s=0,
            state_backend=backend,
            redis_url=REDIS_URL,
            redis_prefix=fresh_prefix(),
        )
        app = create_app(replace(base, **overrides), clock, tracer_provider)
        apps.append(app)
        return app

    yield make
    for app in apps:
        if app.state.redis is not None:
            await app.state.redis.aclose()


@pytest.fixture
def make_limiter(
    backend: str, redis_client: Redis | None, clock: FakeClock
) -> Callable[..., Limiter]:
    def make(capacity: int, refill_per_s: float, max_keys: int) -> Limiter:
        if redis_client is None:
            return RateLimiter(capacity, refill_per_s, max_keys, clock)
        return RedisRateLimiter(
            redis_client, fresh_prefix(), capacity, refill_per_s, max_keys, clock
        )

    return make


@pytest.fixture
def make_store(backend: str, redis_client: Redis | None, clock: FakeClock) -> Callable[..., Store]:
    def make(ttl_s: float, max_keys: int, max_keys_per_client: int) -> Store:
        if redis_client is None:
            return IdempotencyStore(ttl_s, max_keys, max_keys_per_client, clock)
        return RedisIdempotencyStore(
            redis_client, fresh_prefix(), ttl_s, max_keys, max_keys_per_client, clock
        )

    return make


@pytest.fixture
def make_breaker(
    backend: str, redis_client: Redis | None, clock: FakeClock
) -> Callable[..., Breaker]:
    def make(failure_threshold: int, cooldown_s: float) -> Breaker:
        if redis_client is None:
            return CircuitBreaker(failure_threshold, cooldown_s, clock)
        return RedisCircuitBreaker(
            redis_client, fresh_prefix(), failure_threshold, cooldown_s, clock
        )

    return make


def client_for(app: FastAPI, ip: str = "203.0.113.7") -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app, client=(ip, 50000))
    return httpx.AsyncClient(transport=transport, base_url="http://test")


@pytest.fixture
def app(make_app: Callable[..., FastAPI]) -> FastAPI:
    return make_app()


@pytest.fixture
def chaos(app: FastAPI) -> Chaos:
    state: Chaos = app.state.chaos
    return state


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with client_for(app) as c:
        yield c
