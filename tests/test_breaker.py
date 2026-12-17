import asyncio
from collections.abc import Callable

import httpx
import pytest

from chaos_api.breaker import CircuitOpen, State
from chaos_api.state import Breaker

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


async def test_half_open_lets_exactly_one_probe_through(
    make_breaker: Callable[..., Breaker], clock: FakeClock
) -> None:
    breaker = make_breaker(failure_threshold=1, cooldown_s=5)

    async def broken() -> None:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await breaker.call(broken)
    clock.advance(5)

    admitted, release = asyncio.Event(), asyncio.Event()

    async def slow_ok() -> str:
        admitted.set()
        await release.wait()
        return "ok"

    probe = asyncio.create_task(breaker.call(slow_ok))
    await admitted.wait()  # the probe is past the breaker and inside the upstream call
    assert await breaker.current_state() is State.HALF_OPEN
    with pytest.raises(CircuitOpen):
        await breaker.call(slow_ok)
    release.set()
    assert await probe == "ok"
    assert (await breaker.snapshot())["state"] == "closed"


async def test_cancelled_probe_does_not_wedge_half_open(
    make_breaker: Callable[..., Breaker], clock: FakeClock
) -> None:
    breaker = make_breaker(failure_threshold=1, cooldown_s=5)

    async def broken() -> None:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await breaker.call(broken)
    clock.advance(5)

    admitted = asyncio.Event()

    async def hang() -> None:
        admitted.set()
        await asyncio.Event().wait()

    probe = asyncio.create_task(breaker.call(hang))
    await admitted.wait()
    probe.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe
    assert await breaker.current_state() is State.OPEN  # a cancelled probe counts as a failure
    clock.advance(5)

    async def ok() -> str:
        return "ok"

    assert await breaker.call(ok) == "ok"  # the next probe is admitted, not refused


async def test_clock_going_back_while_open_waits_at_most_one_cooldown(
    client: httpx.AsyncClient, clock: FakeClock
) -> None:
    for _ in range(3):
        await fail(client)
    clock.advance(-1000)
    r = await client.post("/chaos/upstream", json={"fail": False})
    assert r.status_code == 503
    assert r.headers["Retry-After"] == "10"  # not 1010
    clock.advance(10)
    assert (await client.post("/chaos/upstream", json={"fail": False})).status_code == 200


async def test_clock_going_back_does_not_stretch_a_dead_probes_lease(
    backend: str, make_breaker: Callable[..., Breaker], clock: FakeClock
) -> None:
    if backend == "memory":
        pytest.skip("no lease in memory: the in-process probe flag clears when the call ends")
    breaker = make_breaker(failure_threshold=1, cooldown_s=5)

    async def broken() -> None:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await breaker.call(broken)
    clock.advance(5)
    admitted = asyncio.Event()

    async def hang() -> None:
        admitted.set()
        await asyncio.Event().wait()

    dead = asyncio.create_task(breaker.call(hang))  # stands in for a worker that died mid-probe
    await admitted.wait()
    clock.advance(-1000)

    async def ok() -> str:
        return "ok"

    with pytest.raises(CircuitOpen):
        await breaker.call(ok)  # the lease still holds, but now for one cooldown at most
    clock.advance(5)
    assert await breaker.call(ok) == "ok"
    dead.cancel()
