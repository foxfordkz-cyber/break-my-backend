"""One plain test for each fault that tests/test_histories.py found. See docs/PROMISES.md."""

import asyncio
import json
import logging
from collections.abc import Callable
from typing import Any

import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from chaos_api.redis_state import RedisIdempotencyStore
from chaos_api.state import Store

from conftest import FakeClock, fresh_prefix

pytestmark = pytest.mark.anyio
only_redis = pytest.mark.parametrize("backend", ["redis"], indirect=True)


class Provider:
    """Takes the money at once. Its answer arrives when the test says so."""

    def __init__(self) -> None:
        self.charges = 0
        self.money_moved, self.answer = asyncio.Event(), asyncio.Event()

    async def charge(self) -> dict[str, Any]:
        self.charges += 1
        self.money_moved.set()
        await self.answer.wait()
        return {"charge": self.charges}


async def cancel_after_the_money_moved(store: Store, provider: Provider) -> None:
    request = asyncio.create_task(store.run("c", "k", "fp", provider.charge))
    await provider.money_moved.wait()
    request.cancel()
    with pytest.raises(asyncio.CancelledError):
        await request


async def test_a_charge_goes_on_when_its_request_is_cancelled(
    make_store: Callable[..., Store],
) -> None:
    store, provider = make_store(ttl_s=3600, max_keys=10, max_keys_per_client=10), Provider()
    await cancel_after_the_money_moved(store, provider)
    repeat = asyncio.create_task(store.run("c", "k", "fp", provider.charge))
    await asyncio.sleep(0)
    provider.answer.set()
    assert await asyncio.wait_for(repeat, 5) == ({"charge": 1}, True)


async def test_shutdown_waits_for_a_charge_whose_request_is_gone(
    make_app: Callable[..., FastAPI],
) -> None:
    app, provider = make_app(), Provider()
    store: Store = app.state.chaos.payments
    async with app.router.lifespan_context(app):
        await cancel_after_the_money_moved(store, provider)
        asyncio.get_running_loop().call_later(0.01, provider.answer.set)
    assert await store.size() == 1


@only_redis
async def test_a_charge_that_outlived_its_lease_is_still_saved(
    redis_client: Redis, clock: FakeClock
) -> None:
    prefix = fresh_prefix()
    store = RedisIdempotencyStore(redis_client, prefix, 3600, 10, 10, clock)

    async def charge() -> dict[str, Any]:
        await redis_client.delete(f"{prefix}idem:{json.dumps(['c', 'k'])}")  # the lease ends
        return {"ok": True}

    assert await store.run("c", "k", "fp", charge) == ({"ok": True}, False)
    assert await store.run("c", "k", "fp", charge) == ({"ok": True}, True)


@only_redis
async def test_an_old_index_entry_does_not_delete_a_new_claim(
    redis_client: Redis, clock: FakeClock
) -> None:
    prefix = fresh_prefix()
    store = RedisIdempotencyStore(redis_client, prefix, 3600, 10, 10, clock)
    record = f"{prefix}idem:{json.dumps(['c', 'k'])}"

    async def charge() -> dict[str, Any]:
        return {}

    async def slow_charge() -> dict[str, Any]:
        clock.advance(3600)  # by now the first payment is an hour old for the app too
        await store.run("another client", "k", "fp", charge)
        assert await redis_client.exists(record)  # or a repeat would charge at the same time
        return {}

    await store.run("c", "k", "fp", charge)
    await redis_client.delete(record)  # the hour is over in Redis, not yet by the app's clock
    assert await store.run("c", "k", "fp", slow_charge) == ({}, False)


@only_redis
async def test_a_claim_whose_answer_came_too_late_does_not_charge(
    redis_client: Redis, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix = fresh_prefix()
    late = RedisIdempotencyStore(redis_client, prefix, 3600, 10, 10, clock, lease_s=0.15)
    other = RedisIdempotencyStore(redis_client, prefix, 3600, 10, 10, clock)
    claim, charges = late._claim, 0

    async def charge() -> dict[str, Any]:
        nonlocal charges
        charges += 1
        return {"charge": charges}

    async def standing_still(**kwargs: Any) -> Any:
        monkeypatch.setattr(late, "_claim", claim)  # only the first answer is late
        answer = await claim(**kwargs)
        assert await other.run("c", "k", "fp", charge) == ({"charge": 1}, False)  # lease is over
        return answer

    monkeypatch.setattr(late, "_claim", standing_still)
    assert await late.run("c", "k", "fp", charge) == ({"charge": 1}, True)


@only_redis
async def test_a_charge_whose_key_was_taken_is_logged(
    redis_client: Redis, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    prefix = fresh_prefix()
    slow = RedisIdempotencyStore(redis_client, prefix, 3600, 10, 10, clock, lease_s=0.05)
    other = RedisIdempotencyStore(redis_client, prefix, 3600, 10, 10, clock)

    async def charge() -> dict[str, Any]:
        return {"payment_id": "second"}

    async def slow_charge() -> dict[str, Any]:
        await other.run("c", "k", "fp", charge)  # waits until the lease of `slow` is over
        return {"payment_id": "first"}

    with caplog.at_level(logging.ERROR):
        assert await slow.run("c", "k", "fp", slow_charge) == ({"payment_id": "first"}, False)
    [record] = caplog.records
    assert json.loads(record.getMessage())["payment"] == {"payment_id": "first"}


@only_redis
async def test_a_save_that_ran_twice_is_not_reported_as_a_lost_key(
    redis_client: Redis,
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = RedisIdempotencyStore(redis_client, fresh_prefix(), 3600, 10, 10, clock)
    complete = store._complete

    async def twice(**kwargs: Any) -> Any:
        await complete(**kwargs)  # its answer got lost, so the store tries again
        return await complete(**kwargs)

    async def charge() -> dict[str, Any]:
        return {"ok": True}

    monkeypatch.setattr(store, "_complete", twice)
    assert await store.run("c", "k", "fp", charge) == ({"ok": True}, False)
    assert await store.run("c", "k", "fp", charge) == ({"ok": True}, True)
    assert caplog.records == []
