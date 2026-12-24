"""One plain test for each fault that tests/test_histories.py found. See docs/PROMISES.md."""

import asyncio
from collections.abc import Callable
from typing import Any

import pytest
from fastapi import FastAPI

from chaos_api.state import Store

pytestmark = pytest.mark.anyio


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
