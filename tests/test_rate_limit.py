import pytest

from chaos_api.ratelimit import TokenBucket

pytestmark = pytest.mark.anyio


def test_bucket_refills_lazily_and_caps_at_capacity():
    bucket = TokenBucket(capacity=5, refill_per_s=0.5, now=0.0)
    for _ in range(5):
        assert bucket.consume(0.0).allowed
    blocked = bucket.consume(0.0)
    assert not blocked.allowed
    assert blocked.retry_after_s == 2  # one token at 0.5 token/s
    assert blocked.reset_after_s == pytest.approx(10.0)
    assert bucket.consume(2.0).allowed  # earned exactly one token
    bucket.consume(1000.0)
    assert bucket.tokens == pytest.approx(4.0)  # capped at 5, then spent one


async def test_sixth_request_gets_429_with_headers(client, clock):
    remaining = []
    for _ in range(5):
        r = await client.post("/chaos/rate-limit")
        assert r.status_code == 200
        remaining.append(int(r.headers["X-RateLimit-Remaining"]))
    assert remaining == [4, 3, 2, 1, 0]

    r = await client.post("/chaos/rate-limit")
    assert r.status_code == 429
    assert r.headers["content-type"].startswith("application/problem+json")
    assert r.headers["Retry-After"] == "2"
    assert r.headers["X-RateLimit-Remaining"] == "0"
    assert r.headers["X-RateLimit-Limit"] == "5"
    assert r.json()["type"].endswith(":rate-limited")

    clock.advance(2.0)
    r = await client.post("/chaos/rate-limit")
    assert r.status_code == 200


async def test_each_session_has_its_own_bucket(client):
    for _ in range(5):
        await client.post("/chaos/rate-limit")
    assert (await client.post("/chaos/rate-limit")).status_code == 429
    other = await client.post("/chaos/rate-limit", headers={"X-Chaos-Session": "another-tab-42"})
    assert other.status_code == 200


async def test_ip_guard_cannot_be_dodged_by_rotating_sessions(make_client):
    async with make_client(guard_capacity=3, guard_refill_per_s=0.01) as c:
        for i in range(3):
            r = await c.post("/chaos/rate-limit", headers={"X-Chaos-Session": f"rotating-{i:04d}"})
            assert r.status_code == 200
        r = await c.post("/chaos/rate-limit", headers={"X-Chaos-Session": "rotating-9999"})
        assert r.status_code == 429
        assert r.headers["X-RateLimit-Scope"] == "ip-guard"


async def test_reset_refills_the_bucket(client):
    for _ in range(6):
        await client.post("/chaos/rate-limit")
    assert (await client.post("/chaos/reset")).json() == {"reset": True}
    r = await client.post("/chaos/rate-limit")
    assert r.status_code == 200 and r.headers["X-RateLimit-Remaining"] == "4"
