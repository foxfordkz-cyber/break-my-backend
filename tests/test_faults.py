"""Injected faults that the other test files don't cover. docs/FAULTS.md links every row."""

import asyncio
import itertools
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from chaos_api import main
from chaos_api.main import Chaos, Settings, create_app

from conftest import FakeClock, client_for

pytestmark = pytest.mark.anyio

PAYMENT = {"amount": 1990, "currency": "KZT"}


async def test_upstream_timeout_is_504_and_opens_the_breaker(
    make_app: Callable[..., FastAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0

    async def hangs(fail: bool, *_: object) -> None:
        nonlocal calls
        calls += 1
        await asyncio.sleep(60)

    monkeypatch.setattr(main, "simulated_upstream", hangs)
    async with client_for(make_app(upstream_timeout_s=0.01)) as c:
        for _ in range(3):
            r = await c.post("/chaos/upstream", json={})
            assert r.status_code == 504
        assert r.json()["breaker"]["state"] == "open"
        r = await c.post("/chaos/upstream", json={})
    assert r.status_code == 503
    assert calls == 3  # the fourth request never reached the upstream


async def test_slow_upstream_answering_after_timeout_is_504_and_opens_breaker(
    make_app: Callable[..., FastAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0

    async def answers_late(fail: bool, *_: object) -> None:
        nonlocal calls
        calls += 1
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            return  # upstream ignored cancellation and returned a late answer

    monkeypatch.setattr(main, "simulated_upstream", answers_late)
    async with client_for(make_app(upstream_timeout_s=0.01)) as c:
        for _ in range(3):
            r = await c.post("/chaos/upstream", json={})
            assert r.status_code == 504
        assert r.json()["breaker"]["state"] == "open"
        r = await c.post("/chaos/upstream", json={})
    assert r.status_code == 503
    assert calls == 3


async def test_slow_upstream_does_not_block_other_requests(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()

    async def first_call_is_slow(fail: bool, *_: object) -> None:
        if not entered.is_set():
            entered.set()
            await release.wait()

    monkeypatch.setattr(main, "simulated_upstream", first_call_is_slow)
    slow = asyncio.create_task(client.post("/chaos/upstream", json={}))
    await entered.wait()
    fast = await client.post("/chaos/upstream", json={})
    assert fast.status_code == 200
    assert not slow.done()
    release.set()
    assert (await slow).status_code == 200  # slow but inside the timeout is a success


async def test_clock_going_back_does_not_refill_the_bucket(
    client: httpx.AsyncClient, clock: FakeClock
) -> None:
    for _ in range(5):
        await client.post("/chaos/rate-limit")
    clock.advance(-3600)
    r = await client.post("/chaos/rate-limit")
    assert r.status_code == 429
    assert r.headers["Retry-After"] == "1"


async def test_clock_going_back_keeps_the_payment_replayable(
    client: httpx.AsyncClient, chaos: Chaos, clock: FakeClock
) -> None:
    headers = {"Idempotency-Key": "skew-key-1"}
    first = await client.post("/chaos/pay", json=PAYMENT, headers=headers)
    clock.advance(-3600)
    again = await client.post("/chaos/pay", json=PAYMENT, headers=headers)
    assert (first.status_code, again.status_code) == (201, 200)
    assert chaos.payments_executed == 1


async def test_clock_going_back_while_open_waits_at_most_one_cooldown(
    client: httpx.AsyncClient, clock: FakeClock
) -> None:
    for _ in range(3):
        await client.post("/chaos/upstream", json={"fail": True})
    clock.advance(-1000)
    r = await client.post("/chaos/upstream", json={})
    assert r.status_code == 503
    assert r.headers["Retry-After"] == "10"  # not 1010
    clock.advance(10)
    assert (await client.post("/chaos/upstream", json={})).status_code == 200


def test_default_clock_ignores_wall_clock_changes() -> None:
    chaos: Chaos = create_app().state.chaos
    assert chaos.clock is time.monotonic


async def test_wall_clock_going_back_does_not_stretch_a_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The Redis backend keeps its shared times in wall-clock time; stream slots are not shared.
    wall = itertools.count(1_790_000_000, -3600)  # every read is an hour earlier
    fake_time = SimpleNamespace(time=lambda: float(next(wall)), monotonic=time.monotonic)
    monkeypatch.setattr(main, "time", fake_time)
    app = create_app(Settings(state_backend="redis", stream_ttl_s=0.1, stream_interval_s=0.01))

    async def snapshot() -> dict[str, Any]:
        return {}  # no Redis needed: only the deadline is under test

    monkeypatch.setattr(app.state.chaos, "snapshot", snapshot)
    async with asyncio.timeout(5), client_for(app) as c:
        r = await c.get("/chaos/metrics/stream")
    assert r.text.endswith('event: bye\ndata: {"reason": "ttl"}\n\n')
