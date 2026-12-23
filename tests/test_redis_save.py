"""What the Redis store does when saving a finished charge fails. Runs without a Redis.

tests/test_redis_shared.py checks the same retry against a real one.
"""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, cast

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from chaos_api.redis_state import CLAIM, COMPLETE, RedisIdempotencyStore

from conftest import FakeClock

pytestmark = pytest.mark.anyio


class LosesConnections:
    """Stands in for Redis: every claim is granted, the first `losses` saves fail."""

    def __init__(self, losses: int) -> None:
        self.losses = losses
        self.ran: list[str] = []

    def register_script(self, source: str) -> Callable[..., Awaitable[Any]]:
        name = {CLAIM: "claim", COMPLETE: "complete"}.get(source, "abort")

        async def script(args: list[str | int]) -> Any:
            self.ran.append(name)
            if name == "complete" and self.ran.count("complete") <= self.losses:
                raise RedisConnectionError("connection lost")
            return ["claimed"] if name == "claim" else 1

        return script


async def pay(redis: LosesConnections, clock: FakeClock) -> tuple[dict[str, Any], bool]:
    store = RedisIdempotencyStore(
        cast(Redis, redis), "test:", 3600, 10, 10, clock, save_waits_s=(0, 0, 0)
    )

    async def charge() -> dict[str, Any]:
        redis.ran.append("charge")
        return {"payment_id": "p1"}

    return await store.run("client", "key", "fingerprint", charge)


async def test_a_finished_charge_is_saved_again_after_a_lost_connection(clock: FakeClock) -> None:
    redis = LosesConnections(losses=3)
    assert await pay(redis, clock) == ({"payment_id": "p1"}, False)
    assert redis.ran == ["claim", "charge"] + ["complete"] * 4


async def test_saving_gives_up_after_four_tries_and_never_charges_again(clock: FakeClock) -> None:
    redis = LosesConnections(losses=100)
    with pytest.raises(RedisConnectionError):
        await pay(redis, clock)
    assert redis.ran == ["claim", "charge"] + ["complete"] * 4


async def test_cancel_during_save_still_finishes_saving_the_charge(clock: FakeClock) -> None:
    save_started, allow_save = asyncio.Event(), asyncio.Event()
    saved = False

    class SlowSave:
        def register_script(self, source: str) -> Callable[..., Awaitable[Any]]:
            async def script(args: list[str | int]) -> Any:
                nonlocal saved
                if source == CLAIM:
                    return ["claimed"]
                if source == COMPLETE:
                    save_started.set()
                    await allow_save.wait()
                    saved = True
                    return 1
                return 0

            return script

    store = RedisIdempotencyStore(cast(Redis, SlowSave()), "test:", 3600, 10, 10, clock)

    async def charge() -> dict[str, Any]:
        return {"payment_id": "p1"}

    task = asyncio.create_task(store.run("c", "k", "fp", charge))
    await save_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    allow_save.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert saved is True
