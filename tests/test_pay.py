import asyncio
from collections.abc import Callable

import httpx
import pytest
from fastapi import FastAPI

from chaos_api.idempotency import IdempotencyStore
from chaos_api.main import Chaos
from chaos_api.state import Store

from conftest import FakeClock, client_for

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


async def test_retry_through_another_proxy_is_still_a_retry(
    make_app: Callable[..., FastAPI],
) -> None:
    # Render's internal hop differs between requests; the visitor does not.
    app = make_app(trust_proxy=True, client_ip_header="CF-Connecting-IP")
    statuses = []
    async with client_for(app) as c:
        for hop in ("10.25.36.213", "10.29.87.5", "10.25.36.213"):
            headers = {
                "Idempotency-Key": "key-hops-1",
                "X-Forwarded-For": f"9.9.9.9, {hop}",
                "CF-Connecting-IP": "9.9.9.9",
            }
            statuses.append((await c.post("/chaos/pay", json=BODY, headers=headers)).status_code)
    assert statuses == [201, 200, 200]
    assert app.state.chaos.payments_executed == 1


async def test_payment_is_refused_when_the_proxy_sends_no_visitor_address(
    make_app: Callable[..., FastAPI],
) -> None:
    # Guessing from X-Forwarded-For here would charge both copies.
    app = make_app(trust_proxy=True, client_ip_header="CF-Connecting-IP")
    statuses = []
    async with client_for(app) as c:
        for hop in ("10.25.36.213", "10.29.87.5"):
            headers = {"Idempotency-Key": "key-hops-2", "X-Forwarded-For": f"9.9.9.9, {hop}"}
            statuses.append((await c.post("/chaos/pay", json=BODY, headers=headers)).status_code)
    assert statuses == [500, 500]
    assert app.state.chaos.payments_executed == 0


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


async def test_store_is_capped(make_store: Callable[..., Store]) -> None:
    store = make_store(ttl_s=3600, max_keys=2, max_keys_per_client=10)

    async def handler() -> dict[str, object]:
        return {}

    for key in ("a", "b", "c"):
        await store.run(key, "k", "fp", handler)
    assert await store.size() == 2
    _, replayed = await store.run("a", "k", "fp", handler)
    assert replayed is False  # "a" was the oldest and got evicted


async def test_failed_handler_is_not_stored_and_frees_the_lock(
    make_store: Callable[..., Store],
) -> None:
    store = make_store(ttl_s=3600, max_keys=10, max_keys_per_client=1)

    async def boom() -> dict[str, object]:
        raise RuntimeError

    async def ok() -> dict[str, object]:
        return {"ok": True}

    with pytest.raises(RuntimeError):
        await store.run("c", "k", "fp", boom)
    assert await store.size() == 0
    if isinstance(store, IdempotencyStore):
        assert store._locks == {}
    # The retry runs again instead of waiting, and the failed try freed its slot in the cap.
    assert await asyncio.wait_for(store.run("c", "k", "fp", ok), 1) == ({"ok": True}, False)


async def test_flood_from_one_ip_cannot_evict_another_clients_record(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(max_idempotency_keys=20, max_idempotency_keys_per_client=5)
    chaos: Chaos = app.state.chaos
    async with client_for(app, "198.51.100.1") as victim, client_for(app, "198.51.100.2") as flood:
        first = await pay(victim, "victim-key")
        statuses = [(await pay(flood, f"flood-key-{i:04}")).status_code for i in range(100)]
        assert statuses == [201] * 5 + [429] * 95
        retry = await pay(victim, "victim-key")
    assert retry.status_code == 200  # still a replay, not a second charge
    assert retry.json()["payment_id"] == first.json()["payment_id"]
    assert chaos.payments_executed == 1 + 5


async def test_parallel_fresh_keys_cannot_overshoot_the_per_client_cap(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(max_idempotency_keys_per_client=5)
    async with client_for(app) as c:
        responses = await asyncio.gather(*(pay(c, f"par-key-{i:04}") for i in range(20)))
    assert sorted(r.status_code for r in responses) == [201] * 5 + [429] * 15


async def test_ipv6_client_and_key_cannot_collide(make_store: Callable[..., Store]) -> None:
    store = make_store(ttl_s=3600, max_keys=10, max_keys_per_client=10)

    async def handler() -> dict[str, object]:
        return {}

    await store.run("2001:db8::1", "2:abc-key", "fp", handler)
    _, replayed = await store.run("2001:db8::1:2", "abc-key", "fp", handler)
    assert replayed is False  # with "ip:key" strings both would be "2001:db8::1:2:abc-key"
