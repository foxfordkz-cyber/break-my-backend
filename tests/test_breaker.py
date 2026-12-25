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


async def test_many_concurrent_requests_in_half_open_admit_exactly_one_probe(
    make_breaker: Callable[..., Breaker], clock: FakeClock
) -> None:
    breaker = make_breaker(failure_threshold=1, cooldown_s=5)

    async def broken() -> None:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await breaker.call(broken)
    clock.advance(5)

    entered, release, all_rejected = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls = 0
    rejected = 0

    async def slow_ok() -> str:
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        return "ok"

    async def attempt() -> str:
        nonlocal rejected
        try:
            return await breaker.call(slow_ok)
        except CircuitOpen:
            rejected += 1
            if rejected == 19:
                all_rejected.set()
            return "open"

    tasks = [asyncio.create_task(attempt()) for _ in range(20)]
    await asyncio.wait_for(entered.wait(), 5)
    await asyncio.wait_for(all_rejected.wait(), 5)
    release.set()
    results = await asyncio.gather(*tasks)
    assert calls == 1
    assert results.count("ok") == 1
    assert results.count("open") == 19
    assert await breaker.current_state() is State.CLOSED


async def test_cancelled_client_in_closed_state_does_not_open_breaker(
    make_breaker: Callable[..., Breaker],
) -> None:
    breaker = make_breaker(failure_threshold=3, cooldown_s=10)

    for _ in range(5):
        entered = asyncio.Event()

        async def slow(flag: asyncio.Event = entered) -> str:
            flag.set()
            await asyncio.Event().wait()
            return "ok"

        task = asyncio.create_task(breaker.call(slow))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await breaker.current_state() is State.CLOSED

    snap = await breaker.snapshot()
    assert snap["state"] == State.CLOSED
    assert snap["failures"] == 0


async def test_slow_call_from_before_outage_does_not_corrupt_recovered_breaker(
    make_breaker: Callable[..., Breaker], clock: FakeClock
) -> None:
    breaker = make_breaker(failure_threshold=2, cooldown_s=5)
    entered, release = asyncio.Event(), asyncio.Event()

    async def old_slow_fail() -> str:
        entered.set()
        await release.wait()
        raise RuntimeError("late failure")

    async def fail_fast() -> str:
        raise RuntimeError("outage")

    async def ok() -> str:
        return "ok"

    old = asyncio.create_task(breaker.call(old_slow_fail))
    await entered.wait()

    for _ in range(2):
        with pytest.raises(RuntimeError):
            await breaker.call(fail_fast)
    assert await breaker.current_state() is State.OPEN

    clock.advance(5)
    assert await breaker.call(ok) == "ok"
    assert (await breaker.snapshot())["failures"] == 0

    release.set()
    with pytest.raises(RuntimeError):
        await old

    snap = await breaker.snapshot()
    assert snap["state"] == State.CLOSED
    assert snap["failures"] == 0


async def test_stale_probe_after_lease_expiry_cannot_corrupt_redis_breaker(
    backend: str, make_breaker: Callable[..., Breaker], clock: FakeClock
) -> None:
    if backend == "memory":
        pytest.skip("no lease in memory: only one probe runs at a time")
    breaker = make_breaker(failure_threshold=2, cooldown_s=5)

    async def broken() -> None:
        raise RuntimeError

    for _ in range(2):
        with pytest.raises(RuntimeError):
            await breaker.call(broken)
    clock.advance(5)

    p1_entered, p1_release = asyncio.Event(), asyncio.Event()
    p2_entered, p2_release = asyncio.Event(), asyncio.Event()

    async def probe1_fails_late() -> str:
        p1_entered.set()
        await p1_release.wait()
        raise RuntimeError("stale probe")

    async def probe2_succeeds() -> str:
        p2_entered.set()
        await p2_release.wait()
        return "ok"

    t1 = asyncio.create_task(breaker.call(probe1_fails_late))
    await p1_entered.wait()

    # Probe 1's lease expires; probe 2 takes over HALF_OPEN.
    clock.advance(5)
    t2 = asyncio.create_task(breaker.call(probe2_succeeds))
    await p2_entered.wait()

    # Stale probe 1 finishes with an error: it must not clear probe 2's lease or reopen.
    p1_release.set()
    with pytest.raises(RuntimeError):
        await t1

    with pytest.raises(CircuitOpen):
        await breaker.call(probe2_succeeds)  # probe 2's lease is still held

    p2_release.set()
    assert await t2 == "ok"
    assert await breaker.current_state() is State.CLOSED
