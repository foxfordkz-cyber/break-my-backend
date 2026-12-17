from collections.abc import Callable

import httpx
import pytest
from fastapi import FastAPI

from chaos_api.state import Limiter

from conftest import FakeClock, client_for

pytestmark = pytest.mark.anyio


async def test_bucket_drains_then_429_with_retry_after(
    client: httpx.AsyncClient, clock: FakeClock
) -> None:
    remaining = []
    for _ in range(5):
        r = await client.post("/chaos/rate-limit")
        assert r.status_code == 200
        remaining.append(r.headers["X-RateLimit-Remaining"])
    assert remaining == ["4", "3", "2", "1", "0"]

    r = await client.post("/chaos/rate-limit")
    assert r.status_code == 429
    assert r.headers["X-RateLimit-Remaining"] == "0"
    assert r.headers["Retry-After"] == "1"  # 1 token/s refill

    clock.advance(1)
    assert (await client.post("/chaos/rate-limit")).status_code == 200


async def test_each_ip_has_its_own_bucket(app: FastAPI) -> None:
    async with client_for(app, "198.51.100.1") as a, client_for(app, "198.51.100.2") as b:
        for _ in range(5):
            await a.post("/chaos/rate-limit")
        assert (await a.post("/chaos/rate-limit")).status_code == 429
        assert (await b.post("/chaos/rate-limit")).status_code == 200


async def test_forwarded_for_is_used_only_when_proxy_is_trusted(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(trust_proxy=True)
    async with client_for(app) as c:
        r = await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": "1.1.1.1, 9.9.9.9"})
        assert r.json()["client_ip"] == "9.9.9.9"  # the entry the proxy appended


async def test_refill_never_exceeds_capacity(
    make_limiter: Callable[..., Limiter], clock: FakeClock
) -> None:
    limiter = make_limiter(capacity=2, refill_per_s=1, max_keys=10)
    await limiter.hit("k")
    clock.advance(1000)
    assert (await limiter.hit("k")).remaining == 1  # refilled to 2, spent 1


async def test_key_count_is_capped_lru(make_limiter: Callable[..., Limiter]) -> None:
    limiter = make_limiter(capacity=1, refill_per_s=1, max_keys=2)
    await limiter.hit("a")
    await limiter.hit("b")
    await limiter.hit("a")  # "a" is now the most recent, so "b" goes first
    await limiter.hit("c")
    assert await limiter.size() == 2
    assert not (await limiter.hit("a")).allowed  # "a" survived with its empty bucket
