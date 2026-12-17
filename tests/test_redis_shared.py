"""Two app instances on one Redis behave like one service. Memory instances can't."""

from collections.abc import Callable

import pytest
from fastapi import FastAPI

from conftest import client_for, fresh_prefix

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("backend", ["redis"], indirect=True)]


async def test_instances_share_one_bucket(make_app: Callable[..., FastAPI]) -> None:
    prefix = fresh_prefix()
    a, b = make_app(redis_prefix=prefix), make_app(redis_prefix=prefix)
    async with client_for(a) as ca, client_for(b) as cb:
        statuses = [(await c.post("/chaos/rate-limit")).status_code for c in (ca, cb) * 3]
    assert statuses == [200] * 5 + [429]  # 5 tokens in total, not 5 per instance


async def test_instances_share_one_breaker(make_app: Callable[..., FastAPI]) -> None:
    prefix = fresh_prefix()
    a, b = make_app(redis_prefix=prefix), make_app(redis_prefix=prefix)
    async with client_for(a) as ca, client_for(b) as cb:
        for _ in range(3):
            await ca.post("/chaos/upstream", json={"fail": True})
        r = await cb.post("/chaos/upstream", json={"fail": False})
    assert r.status_code == 503  # tripped on A, open on B
    assert [t["to"] for t in r.json()["breaker"]["transitions"]] == ["open"]


async def test_instances_replay_each_others_payments(make_app: Callable[..., FastAPI]) -> None:
    prefix = fresh_prefix()
    a, b = make_app(redis_prefix=prefix), make_app(redis_prefix=prefix)
    body, headers = {"amount": 10, "currency": "KZT"}, {"Idempotency-Key": "shared-key-1"}
    async with client_for(a) as ca, client_for(b) as cb:
        first = await ca.post("/chaos/pay", json=body, headers=headers)
        again = await cb.post("/chaos/pay", json=body, headers=headers)
    assert (first.status_code, again.status_code) == (201, 200)
    assert again.json()["payment_id"] == first.json()["payment_id"]
