import pytest

from conftest import ORIGIN

pytestmark = pytest.mark.anyio


async def test_health_and_root(client):
    assert (await client.get("/healthz")).json()["status"] == "ok"
    assert "endpoints" in (await client.get("/")).json()


async def test_every_response_has_timing_and_request_id(client):
    r = await client.post("/chaos/rate-limit", headers={"X-Request-ID": "trace-12345678"})
    assert r.headers["X-Request-ID"] == "trace-12345678"
    assert r.headers["Server-Timing"].startswith("app;dur=")
    assert float(r.headers["X-Response-Time-Ms"]) >= 0
    r = await client.post("/chaos/rate-limit", headers={"X-Request-ID": "<script>"})
    assert r.headers["X-Request-ID"] != "<script>"


async def test_cors_allows_only_the_portfolio(client):
    pre = await client.options(
        "/chaos/pay",
        headers={
            "Origin": ORIGIN,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type, idempotency-key, x-chaos-session",
        },
    )
    assert pre.status_code == 200
    assert pre.headers["access-control-allow-origin"] == ORIGIN

    evil = await client.options(
        "/chaos/pay", headers={"Origin": "https://evil.example", "Access-Control-Request-Method": "POST"}
    )
    assert "access-control-allow-origin" not in evil.headers

    r = await client.post("/chaos/rate-limit", headers={"Origin": ORIGIN})
    exposed = r.headers["access-control-expose-headers"].lower()
    for name in ("retry-after", "x-ratelimit-remaining", "x-circuit-state", "idempotency-replayed", "server-timing"):
        assert name in exposed


async def test_client_ip_comes_from_the_proxy_hop_not_the_client(client):
    r = await client.get("/chaos/whoami", headers={"X-Forwarded-For": "1.2.3.4, 203.0.113.9"})
    assert r.json()["ip"] == "203.0.113.9"  # the left entry was written by the client and is ignored


async def test_unknown_route_is_problem_json(client):
    r = await client.get("/nope")
    assert r.status_code == 404
    assert r.headers["content-type"].startswith("application/problem+json")
