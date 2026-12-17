import asyncio

import pytest

from chaos_api.breaker import CircuitBreaker, State, UpstreamError
from chaos_api.clock import FakeClock

pytestmark = pytest.mark.anyio

FAIL = {"failure_rate": 1.0, "latency_ms": 0}
OK = {"failure_rate": 0.0, "latency_ms": 0}


async def _boom():
    raise UpstreamError("x")


async def _fine():
    return "ok"


async def test_state_machine_closed_open_half_open_closed():
    clock = FakeClock()
    breaker = CircuitBreaker(clock, failure_threshold=3, recovery_s=10)
    for _ in range(3):
        with pytest.raises(UpstreamError):
            await breaker.call(_boom)
    assert breaker.state is State.OPEN
    clock.advance(9.9)
    assert breaker.snapshot()["state"] == "open"
    clock.advance(0.1)
    assert breaker.snapshot()["state"] == "half_open"
    assert await breaker.call(_fine) == "ok"
    assert breaker.state is State.CLOSED
    assert [t["to"] for t in breaker.snapshot()["transitions"]] == ["closed", "half_open", "open"]


async def test_success_resets_the_failure_count():
    breaker = CircuitBreaker(FakeClock(), failure_threshold=3)
    for _ in range(2):
        with pytest.raises(UpstreamError):
            await breaker.call(_boom)
    await breaker.call(_fine)
    with pytest.raises(UpstreamError):
        await breaker.call(_boom)
    assert breaker.state is State.CLOSED


async def test_failures_trip_the_breaker_then_it_fails_fast(client):
    for _ in range(3):
        r = await client.post("/chaos/upstream", json=FAIL)
        assert r.status_code == 502
    assert r.headers["X-Circuit-State"] == "open"
    assert r.headers["Retry-After"] == "10"

    r = await client.post("/chaos/upstream", json=OK)
    assert r.status_code == 503
    assert r.headers["X-Circuit-State"] == "open"
    body = r.json()
    assert body["type"].endswith(":circuit-open")
    assert body["circuit"]["state"] == "open"


async def test_recovers_through_half_open_probe(client, clock):
    for _ in range(3):
        await client.post("/chaos/upstream", json=FAIL)
    clock.advance(10)
    state = (await client.get("/chaos/upstream/state")).json()
    assert state["state"] == "half_open"

    r = await client.post("/chaos/upstream", json=OK)
    assert r.status_code == 200
    assert r.headers["X-Circuit-State"] == "closed"
    assert r.json()["circuit"]["consecutive_failures"] == 0


async def test_failed_probe_reopens_for_a_new_cooldown(client, clock):
    for _ in range(3):
        await client.post("/chaos/upstream", json=FAIL)
    clock.advance(10)
    r = await client.post("/chaos/upstream", json=FAIL)
    assert r.status_code == 502
    assert r.headers["X-Circuit-State"] == "open"
    assert r.headers["Retry-After"] == "10"


async def test_only_one_probe_in_half_open(client, clock):
    for _ in range(3):
        await client.post("/chaos/upstream", json=FAIL)
    clock.advance(10)
    slow_ok = {"failure_rate": 0.0, "latency_ms": 80}
    first, second = await asyncio.gather(
        client.post("/chaos/upstream", json=slow_ok),
        client.post("/chaos/upstream", json=slow_ok),
    )
    statuses = sorted([first.status_code, second.status_code])
    assert statuses == [200, 503]
    busy = first if first.status_code == 503 else second
    assert busy.json()["type"].endswith(":circuit-half-open-busy")


async def test_slow_upstream_is_a_504_and_counts_as_failure(client):
    r = await client.post("/chaos/upstream", json={"failure_rate": 0.0, "latency_ms": 400})
    assert r.status_code == 504
    assert r.json()["circuit"]["consecutive_failures"] == 1
    assert "upstream;dur=" in r.headers["Server-Timing"]


async def test_empty_body_uses_defaults_and_bad_knobs_are_422(client):
    r = await client.post("/chaos/upstream")
    assert r.status_code in (200, 502)
    r = await client.post("/chaos/upstream", json={"failure_rate": 2})
    assert r.status_code == 422
    r = await client.post("/chaos/upstream", json={"failure_rate": "0.5"})
    assert r.status_code == 422
