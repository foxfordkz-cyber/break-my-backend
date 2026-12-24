import asyncio
from collections.abc import AsyncIterator, Callable

import httpx
import pytest
from fastapi import FastAPI

from chaos_api import main

from conftest import FakeClock, client_for

pytestmark = pytest.mark.anyio

JSON = {"Content-Type": "application/json"}
PAY = {"Idempotency-Key": "sec-key-01", **JSON}


async def test_security_headers_on_every_response(client: httpx.AsyncClient) -> None:
    for r in (
        await client.get("/health"),
        await client.post("/chaos/rate-limit"),
        await client.get("/nope"),
    ):
        assert r.headers["x-content-type-options"] == "nosniff"
        assert r.headers["x-frame-options"] == "DENY"
        assert r.headers["referrer-policy"] == "no-referrer"
        assert r.headers["strict-transport-security"] == "max-age=31536000"
        assert r.headers["content-security-policy"] == "default-src 'none'; frame-ancestors 'none'"


async def test_responses_are_not_cached_unless_the_route_says_so(
    client: httpx.AsyncClient, clock: FakeClock
) -> None:
    r = await client.post("/chaos/pay", json={"amount": 10, "currency": "KZT"}, headers=PAY)
    assert r.headers["cache-control"] == "no-store"
    clock.step = 100  # the stream ends at its first clock check
    r = await client.get("/chaos/metrics/stream")
    assert r.headers["cache-control"] == "no-cache"  # the SSE route's own value


async def test_docs_page_still_loads_its_scripts(client: httpx.AsyncClient) -> None:
    r = await client.get("/docs")
    assert r.status_code == 200
    assert "content-security-policy" not in r.headers
    assert r.headers["x-content-type-options"] == "nosniff"


async def test_body_over_the_limit_is_413_by_content_length(client: httpx.AsyncClient) -> None:
    r = await client.post("/chaos/query", content=b"x" * 8193, headers=JSON)
    assert r.status_code == 413
    assert r.json() == {"detail": "Request body is larger than 8192 bytes"}
    assert r.headers["x-content-type-options"] == "nosniff"


async def test_body_over_the_limit_is_413_without_content_length(
    client: httpx.AsyncClient,
) -> None:
    async def chunks() -> AsyncIterator[bytes]:  # a stream is sent chunked, no Content-Length
        for _ in range(9):
            yield b"x" * 1024

    r = await client.post("/chaos/query", content=chunks(), headers=JSON)
    assert "content-length" not in r.request.headers
    assert r.status_code == 413


async def test_body_at_the_limit_is_still_parsed(client: httpx.AsyncClient) -> None:
    body = b'{"name": "lamp"}'.ljust(8192)  # JSON allows trailing whitespace
    r = await client.post("/chaos/query", content=body, headers=JSON)
    assert r.status_code == 200


@pytest.mark.parametrize("content_type", [None, "text/plain", "application/x-www-form-urlencoded"])
async def test_json_routes_require_json_content_type(
    client: httpx.AsyncClient, content_type: str | None
) -> None:
    headers = {"Content-Type": content_type} if content_type else {}
    for path in ("/chaos/query", "/chaos/upstream", "/chaos/pay"):
        r = await client.post(path, content=b'{"name": "lamp"}', headers=headers)
        assert r.status_code == 415, path
        assert r.json() == {"detail": "Content-Type must be application/json"}


async def test_json_with_charset_is_accepted(client: httpx.AsyncClient) -> None:
    headers = {"Content-Type": "application/json; charset=utf-8"}
    r = await client.post("/chaos/query", content=b'{"name": "lamp"}', headers=headers)
    assert r.status_code == 200


async def test_rate_limit_still_takes_an_empty_post(client: httpx.AsyncClient) -> None:
    assert (await client.post("/chaos/rate-limit")).status_code == 200


async def test_rejections_keep_cors_headers(client: httpx.AsyncClient) -> None:
    origin = {"Origin": "https://foxfordkz-cyber.github.io"}
    r = await client.post("/chaos/query", content=b"{}", headers={**origin, "Content-Type": "x/y"})
    assert r.status_code == 415
    assert r.headers["access-control-allow-origin"] == origin["Origin"]


UNPRINTABLE = {
    "nan": '{"amount": NaN, "currency": "KZT"}',
    "infinity": '{"amount": 1e999, "currency": "KZT"}',
    "half a surrogate pair": r'{"amount": 1, "currency": "\ud800"}',
    "in a key": r'{"amount": 1, "currency": "KZT", "\ud800": 1}',
    "1,500 nested lists": '{"amount": ' + "[" * 1500 + "]" * 1500 + ', "currency": "KZT"}',
}


@pytest.mark.parametrize("body", UNPRINTABLE.values(), ids=UNPRINTABLE.keys())
async def test_input_that_json_cannot_repeat_is_still_422(
    client: httpx.AsyncClient, body: str
) -> None:
    # A 422 repeats the bad input. json.loads accepts these, but they can't be written into the
    # answer, so the error about the error was a 500 with a traceback in the log.
    r = await client.post("/chaos/pay", content=body, headers=PAY)
    assert r.status_code == 422
    (error,) = r.json()["detail"]
    assert error["loc"][0] == "body"
    assert error["msg"]


async def test_other_validation_errors_still_repeat_the_input(client: httpx.AsyncClient) -> None:
    body = {"amount": -5, "currency": "KZT"}
    r = await client.post("/chaos/pay", json=body, headers=PAY)
    assert r.status_code == 422
    assert r.json()["detail"][0]["input"] == -5


@pytest.mark.parametrize("sent_first", [b"", b'{"amount": 5000, '], ids=["nothing", "half"])
async def test_body_that_never_arrives_is_408(
    make_app: Callable[..., FastAPI], sent_first: bytes
) -> None:
    # The request held a task and a connection for as long as the client liked: the size of a
    # body was limited, the time was not.
    async def stalls() -> AsyncIterator[bytes]:
        yield sent_first
        await asyncio.Event().wait()

    app = make_app(max_body_s=0.05)
    async with asyncio.timeout(5), client_for(app) as c:
        r = await c.post("/chaos/pay", content=stalls(), headers=PAY)
    assert r.status_code == 408
    assert r.json() == {"detail": "Request body did not arrive within 0.05 s"}
    assert r.headers["connection"] == "close"  # the rest of the body must not become a request
    assert app.state.chaos.payments_executed == 0


async def test_a_dripping_body_gets_no_new_time_with_every_byte(
    make_app: Callable[..., FastAPI],
) -> None:
    async def drips() -> AsyncIterator[bytes]:
        while True:
            yield b" "
            await asyncio.sleep(0.01)

    async with asyncio.timeout(5), client_for(make_app(max_body_s=0.1)) as c:
        r = await c.post("/chaos/query", content=drips(), headers=JSON)
    assert r.status_code == 408


async def test_the_time_limit_ends_with_the_body(
    make_app: Callable[..., FastAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only the client is on the clock: an upstream that is slower than the limit is no 408.
    async def slow_upstream(*_: object) -> None:
        await asyncio.sleep(0.2)

    monkeypatch.setattr(main, "simulated_upstream", slow_upstream)
    async with client_for(make_app(max_body_s=0.05)) as c:
        r = await c.post("/chaos/upstream", json={})
    assert r.status_code == 200


@pytest.mark.parametrize(
    ("behind_proxy", "location"),
    [("CF-Connecting-IP", "https://test/health"), ("", "http://test/health")],
    ids=["behind a proxy", "no proxy"],
)
async def test_redirects_keep_https_only_behind_a_proxy(
    make_app: Callable[..., FastAPI], behind_proxy: str, location: str
) -> None:
    # The proxy ends TLS, so the app sees http. uvicorn no longer reads X-Forwarded-Proto.
    app = make_app(client_ip_header=behind_proxy)
    async with client_for(app) as c:
        r = await c.get("/health/", headers={"X-Forwarded-Proto": "https"})
    assert r.status_code == 307
    assert r.headers["location"] == location
