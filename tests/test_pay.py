import asyncio

import httpx
import pytest

from chaos_api.idempotency import IdempotencyStore
from chaos_api.main import Chaos

from conftest import FakeClock

pytestmark = pytest.mark.anyio

BODY = {"amount": 5000, "currency": "KZT"}


async def pay(
    client: httpx.AsyncClient, key: str, body: dict[str, object] = BODY
) -> httpx.Response:
    return await client.post("/chaos/pay", json=body, headers={"Idempotency-Key": key})


async def test_retry_replays_without_second_charge(client: httpx.AsyncClient, chaos: Chaos) -> None:
    first = await pay(client, "key-00001")
    again = await pay(client, "key-00001")
    assert first.status_code == 201
    assert again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["payment_id"] == first.json()["payment_id"]
    assert chaos.payments_executed == 1


async def test_same_key_different_payload_is_409(client: httpx.AsyncClient, chaos: Chaos) -> None:
    await pay(client, "key-00002")
    r = await pay(client, "key-00002", {"amount": 9999, "currency": "KZT"})
    assert r.status_code == 409
    assert chaos.payments_executed == 1


async def test_concurrent_identical_requests_execute_once(
    client: httpx.AsyncClient, chaos: Chaos
) -> None:
    responses = await asyncio.gather(*(pay(client, "key-race-1") for _ in range(20)))
    statuses = sorted(r.status_code for r in responses)
    assert statuses == [200] * 19 + [201]
    assert len({r.json()["payment_id"] for r in responses}) == 1
    assert chaos.payments_executed == 1


async def test_key_header_is_required_and_checked(client: httpx.AsyncClient) -> None:
    assert (await client.post("/chaos/pay", json=BODY)).status_code == 422
    assert (await pay(client, "short")).status_code == 422
    assert (await pay(client, "key-00003", {"amount": -1, "currency": "KZT"})).status_code == 422


async def test_key_expires_after_ttl(
    client: httpx.AsyncClient, chaos: Chaos, clock: FakeClock
) -> None:
    await pay(client, "key-00004")
    clock.advance(3600)
    assert (await pay(client, "key-00004")).status_code == 201
    assert chaos.payments_executed == 2


async def test_store_is_capped(clock: FakeClock) -> None:
    store = IdempotencyStore(ttl_s=3600, max_keys=2, clock=clock)

    async def handler() -> dict[str, object]:
        return {}

    for key in ("a", "b", "c"):
        await store.run(key, "fp", handler)
    assert len(store) == 2
    _, replayed = await store.run("a", "fp", handler)
    assert replayed is False  # "a" was the oldest and got evicted


async def test_failed_handler_is_not_stored_and_frees_the_lock(clock: FakeClock) -> None:
    store = IdempotencyStore(ttl_s=3600, max_keys=10, clock=clock)

    async def boom() -> dict[str, object]:
        raise RuntimeError

    with pytest.raises(RuntimeError):
        await store.run("k", "fp", boom)
    assert len(store) == 0
    assert store._locks == {}
