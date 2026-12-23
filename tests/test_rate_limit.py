from collections.abc import Callable

import httpx
import pytest
from fastapi import FastAPI

from chaos_api.main import Settings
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


async def test_client_ip_header_wins_over_forwarded_for(make_app: Callable[..., FastAPI]) -> None:
    app = make_app(trust_proxy=True, client_ip_header="CF-Connecting-IP")
    forwarded = {"X-Forwarded-For": "1.1.1.1, 10.25.36.213"}
    async with client_for(app) as c:
        r = await c.post("/chaos/rate-limit", headers={**forwarded, "CF-Connecting-IP": "9.9.9.9"})
        assert r.json()["client_ip"] == "9.9.9.9"
        r = await c.post("/chaos/rate-limit", headers=forwarded)
        assert r.status_code == 500  # header missing: an error, not the proxy's own address


def test_render_uses_the_cloudflare_header(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CLIENT_IP_HEADER", raising=False)
    monkeypatch.delenv("RENDER", raising=False)
    assert Settings().client_ip_header == ""
    monkeypatch.setenv("RENDER", "true")
    assert Settings().client_ip_header == "CF-Connecting-IP"
    monkeypatch.setenv("CLIENT_IP_HEADER", "X-Real-IP")
    assert Settings().client_ip_header == "X-Real-IP"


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


async def test_duplicate_forwarded_for_headers_use_the_last_header(
    make_app: Callable[..., FastAPI],
) -> None:
    # A proxy may add a second X-Forwarded-For header instead of joining onto the client's.
    app = make_app(trust_proxy=True)
    async with client_for(app) as c:
        for i in range(5):
            headers = [("X-Forwarded-For", f"198.51.100.{i}"), ("X-Forwarded-For", "9.9.9.9")]
            r = await c.post("/chaos/rate-limit", headers=headers)
            assert r.status_code == 200
            assert r.json()["client_ip"] == "9.9.9.9"
        headers = [("X-Forwarded-For", "198.51.100.99"), ("X-Forwarded-For", "9.9.9.9")]
        assert (await c.post("/chaos/rate-limit", headers=headers)).status_code == 429


async def test_untrusted_proxy_ignores_spoofed_visitor_headers(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(trust_proxy=False, client_ip_header="")
    spoof_headers = [
        {"X-Forwarded-For": "1.1.1.1"},
        {"X-Real-IP": "1.1.1.2"},
        {"CF-Connecting-IP": "1.1.1.3"},
        {"True-Client-IP": "1.1.1.4"},
        {"Forwarded": "for=1.1.1.5"},
        {"X-Forwarded-For": "1.1.1.6", "CF-Connecting-IP": "1.1.1.7"},
    ]
    async with client_for(app, "203.0.113.7") as c:
        statuses = []
        for hdrs in spoof_headers:
            r = await c.post("/chaos/rate-limit", headers=hdrs)
            statuses.append(r.status_code)
            if r.status_code == 200:
                assert r.json()["client_ip"] == "203.0.113.7"
    assert statuses == [200] * 5 + [429]


async def test_malformed_or_overlong_headers_cannot_forge_a_bucket(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(trust_proxy=True)
    bad_xff = ["203.0.113.7, ", "   ", "not-an-ip", "x" * 4000, "1.1.1.1, " + "y" * 4000]
    async with client_for(app, "203.0.113.7") as c:
        for val in bad_xff:
            r = await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": val})
            assert r.status_code == 200
            assert r.json()["client_ip"] == "203.0.113.7"
        # A 6th request with long Cookie / X-Request-ID still hits the same exhausted peer bucket.
        long_headers = {
            "X-Forwarded-For": "z" * 4000,
            "Cookie": "session=" + "s" * 4000,
            "X-Request-ID": "r" * 4000,
        }
        r = await c.post("/chaos/rate-limit", headers=long_headers)
        assert r.status_code == 429
    assert await app.state.chaos.limiter.size() == 1


async def test_client_ip_header_rejects_blank_invalid_and_duplicate_values(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(client_ip_header="CF-Connecting-IP")
    async with client_for(app) as c:
        for bad in ("", "   ", "not-an-ip", "x" * 4000, "9.9.9.9, 8.8.8.8"):
            r = await c.post("/chaos/rate-limit", headers={"CF-Connecting-IP": bad})
            assert r.status_code == 500, bad
        dup = [("CF-Connecting-IP", "1.1.1.1"), ("CF-Connecting-IP", "9.9.9.9")]
        assert (await c.post("/chaos/rate-limit", headers=dup)).status_code == 500


async def test_ipv6_neighbours_in_same_64_share_one_rate_limit_bucket(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(trust_proxy=True)
    async with client_for(app) as c:
        for host in range(1, 6):
            r = await c.post(
                "/chaos/rate-limit", headers={"X-Forwarded-For": f"2001:db8:1:2::{host}"}
            )
            assert r.status_code == 200
            assert r.json()["client_ip"] == f"2001:db8:1:2::{host}"
        neighbour = await c.post(
            "/chaos/rate-limit", headers={"X-Forwarded-For": "2001:db8:1:2::6"}
        )
        assert neighbour.status_code == 429
        other_subnet = await c.post(
            "/chaos/rate-limit", headers={"X-Forwarded-For": "2001:db8:1:3::1"}
        )
        assert other_subnet.status_code == 200


async def test_non_canonical_ipv6_and_ipv4_mapped_share_bucket_and_payment_scope(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(trust_proxy=True)
    body = {"amount": 5000, "currency": "KZT"}
    async with client_for(app) as c:
        for _ in range(5):
            assert (
                await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": "2001:db8::1"})
            ).status_code == 200
        assert (
            await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": "2001:0DB8:0:0::1"})
        ).status_code == 429

        for _ in range(5):
            assert (
                await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": "203.0.113.7"})
            ).status_code == 200
        assert (
            await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": "::ffff:203.0.113.7"})
        ).status_code == 429

        p1 = await c.post(
            "/chaos/pay",
            json=body,
            headers={"Idempotency-Key": "canon-v6-1", "X-Forwarded-For": "2001:db8::1"},
        )
        p2 = await c.post(
            "/chaos/pay",
            json=body,
            headers={"Idempotency-Key": "canon-v6-1", "X-Forwarded-For": "2001:0DB8::1"},
        )
        assert (p1.status_code, p2.status_code) == (201, 200)
        assert p1.json()["payment_id"] == p2.json()["payment_id"]

        p3 = await c.post(
            "/chaos/pay",
            json=body,
            headers={"Idempotency-Key": "canon-v4-1", "X-Forwarded-For": "203.0.113.7"},
        )
        p4 = await c.post(
            "/chaos/pay",
            json=body,
            headers={"Idempotency-Key": "canon-v4-1", "X-Forwarded-For": "::ffff:203.0.113.7"},
        )
        assert (p3.status_code, p4.status_code) == (201, 200)
        assert p3.json()["payment_id"] == p4.json()["payment_id"]
    assert app.state.chaos.payments_executed == 2
