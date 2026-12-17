import asyncio
import uuid

import pytest

pytestmark = pytest.mark.anyio

BODY = {"amount_kzt": 5000, "customer": "Aigul", "note": "pay on Friday"}


def key() -> str:
    return str(uuid.uuid4())


async def test_key_is_required_and_checked(client):
    r = await client.post("/chaos/pay", json=BODY)
    assert r.status_code == 400
    assert r.json()["type"].endswith(":idempotency-key-required")
    r = await client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": "bad key!"})
    assert r.status_code == 400
    assert r.json()["type"].endswith(":idempotency-key-invalid")


async def test_retry_with_same_key_replays_without_a_second_charge(client):
    k = key()
    first = await client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": k})
    assert first.status_code == 201
    assert first.headers["Idempotency-Replayed"] == "false"
    again = await client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": k})
    assert again.status_code == 201
    assert again.headers["Idempotency-Replayed"] == "true"
    assert again.json()["payment"] == first.json()["payment"]
    assert again.json()["ledger"] == {"charges": 1, "total_kzt": 5000}


async def test_same_key_different_body_is_409(client):
    k = key()
    await client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": k})
    r = await client.post("/chaos/pay", json={**BODY, "amount_kzt": 50000}, headers={"Idempotency-Key": k})
    assert r.status_code == 409
    assert r.json()["type"].endswith(":idempotency-key-reused")
    assert r.json()["ledger"] == {"charges": 1, "total_kzt": 5000}


async def test_five_concurrent_clicks_charge_once(client):
    k = key()
    responses = await asyncio.gather(
        *[client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": k}) for _ in range(5)]
    )
    assert [r.status_code for r in responses] == [201] * 5
    replayed = sorted(r.headers["Idempotency-Replayed"] for r in responses)
    assert replayed == ["false", "true", "true", "true", "true"]
    assert len({r.json()["payment"]["id"] for r in responses}) == 1
    ledger = (await client.get("/chaos/pay/ledger")).json()
    assert ledger == {"charges": 1, "total_kzt": 5000}


async def test_concurrent_conflicting_body_waits_then_gets_409(client):
    k = key()
    ok, conflict = await asyncio.gather(
        client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": k}),
        client.post("/chaos/pay", json={**BODY, "amount_kzt": 1}, headers={"Idempotency-Key": k}),
    )
    assert ok.status_code == 201
    assert conflict.status_code == 409


async def test_naive_mode_really_double_charges(client):
    k = key()
    responses = await asyncio.gather(
        *[client.post("/chaos/pay?guard=off", json=BODY, headers={"Idempotency-Key": k}) for _ in range(5)]
    )
    assert len({r.json()["payment"]["id"] for r in responses}) == 5
    ledger = (await client.get("/chaos/pay/ledger")).json()
    assert ledger == {"charges": 5, "total_kzt": 25000}


async def test_naive_mode_silently_ignores_a_changed_amount(client):
    k = key()
    await client.post("/chaos/pay?guard=off", json=BODY, headers={"Idempotency-Key": k})
    r = await client.post("/chaos/pay?guard=off", json={**BODY, "amount_kzt": 50000}, headers={"Idempotency-Key": k})
    assert r.status_code == 201
    assert r.json()["payment"]["amount_kzt"] == 5000  # wrong answer, no error: that's the bug


async def test_keys_are_scoped_per_visitor(client):
    k = key()
    a = await client.post("/chaos/pay", json=BODY, headers={"Idempotency-Key": k})
    b = await client.post(
        "/chaos/pay", json={**BODY, "amount_kzt": 7}, headers={"Idempotency-Key": k, "X-Chaos-Session": "someone-else-1"}
    )
    assert a.status_code == 201 and b.status_code == 201


async def test_payment_body_is_strict(client):
    h = {"Idempotency-Key": key()}
    assert (await client.post("/chaos/pay", json={**BODY, "amount_kzt": "5000"}, headers=h)).status_code == 422
    assert (await client.post("/chaos/pay", json={**BODY, "amount_kzt": -1}, headers=h)).status_code == 422
    assert (await client.post("/chaos/pay", json={**BODY, "admin": True}, headers=h)).status_code == 422
