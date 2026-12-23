import json
import logging
from collections.abc import Callable

import httpx
import pytest
from fastapi import FastAPI
from prometheus_client.parser import text_string_to_metric_families

from chaos_api.main import Chaos

from conftest import FakeClock, client_for

pytestmark = pytest.mark.anyio

PAY = {"amount": 5000, "currency": "KZT"}


Samples = list[tuple[str, dict[str, str], float]]


async def scrape(client: httpx.AsyncClient) -> Samples:
    r = await client.get("/metrics")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain; version=0.0.4")
    return [
        (s.name, s.labels, s.value)
        for family in text_string_to_metric_families(r.text)
        for s in family.samples
    ]


def value(samples: Samples, name: str, **labels: str) -> float:
    [found] = [v for n, lbl, v in samples if n == name and lbl == labels]
    return found


def routes_seen(samples: Samples) -> set[str]:
    return {
        f"{lbl['route']} {lbl['status']}"
        for n, lbl, _ in samples
        if n == "http_request_duration_seconds_count"
    }


async def test_counters_follow_real_traffic(
    client: httpx.AsyncClient, chaos: Chaos, clock: FakeClock
) -> None:
    for _ in range(7):
        await client.post("/chaos/rate-limit")  # 5 allowed, 2 rejected
    key = {"Idempotency-Key": "obs-key-1"}
    await client.post("/chaos/pay", json=PAY, headers=key)
    await client.post("/chaos/pay", json=PAY, headers=key)  # replay
    await client.post("/chaos/pay", json={**PAY, "amount": 1}, headers=key)  # conflict
    for _ in range(3):
        await client.post("/chaos/upstream", json={"fail": True})  # opens the breaker
    chaos.streams = {"s1": clock.now + 30, "s2": clock.now + 30}

    m = await scrape(client)
    assert value(m, "chaos_rate_limit_rejections_total") == 2
    assert value(m, "chaos_idempotency_replays_total") == 1
    assert value(m, "chaos_idempotency_conflicts_total") == 1
    assert value(m, "chaos_active_streams") == 2
    for state, expected in {"open": 1, "closed": 0, "half_open": 0}.items():
        assert value(m, "chaos_breaker_state", chaos_breaker_state=state) == expected
    count = "http_request_duration_seconds_count"
    assert value(m, count, route="/chaos/rate-limit", status="200") == 5
    assert routes_seen(m) == {
        "/chaos/rate-limit 200",
        "/chaos/rate-limit 429",
        "/chaos/pay 201",
        "/chaos/pay 200",
        "/chaos/pay 409",
        "/chaos/upstream 502",
    }


async def test_labels_never_carry_ips_keys_or_raw_paths(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app()
    for i in range(30):
        async with client_for(app, f"198.51.100.{i}") as c:
            await c.post("/chaos/pay", json=PAY, headers={"Idempotency-Key": f"secret-key-{i:03}"})
            await c.get(f"/probe/{i}/etc/passwd")
    async with client_for(app) as c:
        text = (await c.get("/metrics")).text
        m = await scrape(c)
    assert "198.51.100" not in text
    assert "secret-key" not in text
    assert "passwd" not in text
    assert routes_seen(m) == {"/chaos/pay 201", "unmatched 404", "/metrics 200"}


async def test_request_id_is_echoed_or_generated(client: httpx.AsyncClient) -> None:
    sent = await client.get("/health", headers={"X-Request-ID": "trace-abc.123"})
    assert sent.headers["X-Request-ID"] == "trace-abc.123"

    generated = await client.get("/health")
    assert len(generated.headers["X-Request-ID"]) == 32

    hostile = await client.get("/health", headers={"X-Request-ID": "a" * 65})
    assert hostile.headers["X-Request-ID"] != "a" * 65  # too long: replaced, not trusted


async def test_one_json_log_line_per_request(
    client: httpx.AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.INFO, logger="chaos_api.access"):
        r = await client.post(
            "/chaos/upstream", json={"fail": True}, headers={"X-Request-ID": "req-42"}
        )
    assert r.status_code == 502
    [record] = [rec for rec in caplog.records if rec.name == "chaos_api.access"]
    line = json.loads(record.getMessage())
    assert line.pop("latency_ms") >= 0
    assert line == {
        "request_id": "req-42",
        "method": "POST",
        "path": "/chaos/upstream",
        "route": "/chaos/upstream",
        "status": 502,
    }


async def test_debug_client_ip_is_off_by_default(client: httpx.AsyncClient) -> None:
    assert (await client.get("/debug/client-ip")).status_code == 404


async def test_debug_client_ip_still_answers_when_the_header_is_missing(
    make_app: Callable[..., FastAPI],
) -> None:
    app = make_app(debug_client_ip=True, trust_proxy=True, client_ip_header="CF-Connecting-IP")
    async with client_for(app) as c:
        r = await c.get("/debug/client-ip", headers={"X-Forwarded-For": "9.9.9.9, 10.25.36.213"})
    assert r.status_code == 200
    assert r.json()["client_ip"] is None
    assert r.json()["x_forwarded_for"] == "9.9.9.9, 10.25.36.213"


@pytest.mark.parametrize(("trust_proxy", "used"), [(False, "203.0.113.7"), (True, "9.9.9.9")])
async def test_debug_client_ip_shows_what_the_app_would_use(
    make_app: Callable[..., FastAPI], trust_proxy: bool, used: str
) -> None:
    app = make_app(debug_client_ip=True, trust_proxy=trust_proxy)
    async with client_for(app) as c:
        r = await c.get("/debug/client-ip", headers={"X-Forwarded-For": "1.1.1.1, 9.9.9.9"})
    assert r.json() == {
        "x_forwarded_for": "1.1.1.1, 9.9.9.9",
        "peer": "203.0.113.7",
        "client_ip": used,
        "trust_proxy": trust_proxy,
    }
