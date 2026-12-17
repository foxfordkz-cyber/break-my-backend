import asyncio

import httpx
import pytest

from chaos_api.breaker import CircuitBreaker, CircuitOpen, State

from conftest import FakeClock

pytestmark = pytest.mark.anyio


async def fail(client: httpx.AsyncClient) -> httpx.Response:
    return await client.post("/chaos/upstream", json={"fail": True})


async def test_closed_open_half_open_closed(client: httpx.AsyncClient, clock: FakeClock) -> None:
    for _ in range(3):
        assert (await fail(client)).status_code == 502

    r = await client.post("/chaos/upstream", json={"fail": False})
    assert r.status_code == 503  # a healthy upstream is not even called while OPEN
    assert r.headers["Retry-After"] == "10"
    assert r.json()["breaker"]["state"] == "open"

    clock.advance(10)
    r = await client.post("/chaos/upstream", json={"fail": False})
    assert r.status_code == 200
    breaker = r.json()["breaker"]
    assert breaker["state"] == "closed"
    assert [(t["from"], t["to"], t["at"]) for t in breaker["transitions"]] == [
        ("closed", "open", 1000.0),
        ("open", "half_open", 1010.0),
        ("half_open", "closed", 1010.0),
    ]


async def test_failed_probe_reopens(client: httpx.AsyncClient, clock: FakeClock) -> None:
    for _ in range(3):
        await fail(client)
    clock.advance(10)
    r = await fail(client)
    assert r.status_code == 502
    assert r.json()["breaker"]["state"] == "open"
    assert (await client.post("/chaos/upstream", json={"fail": False})).status_code == 503


async def test_success_resets_failure_count(client: httpx.AsyncClient) -> None:
    await fail(client)
    await fail(client)
    await client.post("/chaos/upstream", json={"fail": False})
    breaker = (await fail(client)).json()["breaker"]
    assert (breaker["state"], breaker["failures"]) == ("closed", 1)


async def test_half_open_lets_exactly_one_probe_through(clock: FakeClock) -> None:
    breaker = CircuitBreaker(failure_threshold=1, cooldown_s=5, clock=clock)

    async def broken() -> None:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await breaker.call(broken)
    clock.advance(5)

    release = asyncio.Event()

    async def slow_ok() -> str:
        await release.wait()
        return "ok"

    probe = asyncio.create_task(breaker.call(slow_ok))
    await asyncio.sleep(0)  # let the probe get admitted (a yield, not a time wait)
    assert breaker.state is State.HALF_OPEN
    with pytest.raises(CircuitOpen):
        await breaker.call(slow_ok)
    release.set()
    assert await probe == "ok"
    assert breaker.snapshot()["state"] == "closed"


async def test_cancelled_probe_does_not_wedge_half_open(clock: FakeClock) -> None:
    breaker = CircuitBreaker(failure_threshold=1, cooldown_s=5, clock=clock)

    async def broken() -> None:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await breaker.call(broken)
    clock.advance(5)

    probe = asyncio.create_task(breaker.call(asyncio.Event().wait))
    await asyncio.sleep(0)
    probe.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe
    assert breaker.probe_in_flight is False
    assert breaker.state is State.OPEN  # a cancelled probe counts as a failure
