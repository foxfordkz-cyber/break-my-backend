import httpx
import pytest

from chaos_api.main import Chaos

from conftest import FakeClock

pytestmark = pytest.mark.anyio


async def test_stream_ends_at_ttl_and_frees_its_slot(
    client: httpx.AsyncClient, chaos: Chaos, clock: FakeClock
) -> None:
    clock.step = 20  # every clock read moves time 20 s; TTL is 60 s
    r = await client.get("/chaos/metrics/stream")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    events = [block for block in r.text.split("\n\n") if block]
    assert events[0].startswith("event: metrics\ndata: {")
    assert events[-1].startswith("event: bye")
    assert chaos.streams == {}


async def test_extra_stream_is_rejected_with_503(
    client: httpx.AsyncClient, chaos: Chaos, clock: FakeClock
) -> None:
    chaos.streams = {f"s{i}": clock.now + 30 for i in range(20)}  # 20 open streams = the cap
    r = await client.get("/chaos/metrics/stream")
    assert r.status_code == 503
    assert r.headers["Retry-After"] == "30"


async def test_expired_slots_are_reclaimed(
    client: httpx.AsyncClient, chaos: Chaos, clock: FakeClock
) -> None:
    chaos.streams = {f"s{i}": clock.now for i in range(20)}  # leaked, deadline reached
    clock.step = 100
    assert (await client.get("/chaos/metrics/stream")).status_code == 200


async def test_health(client: httpx.AsyncClient) -> None:
    assert (await client.get("/health")).json() == {"status": "ok"}


@pytest.mark.parametrize(
    ("origin", "allowed"),
    [
        ("https://foxfordkz-cyber.github.io", True),
        ("http://localhost:5173", True),
        ("http://localhost", True),
        ("http://localhost.evil.com", False),
        ("http://localhost:5173.evil.com", False),
        ("https://localhost:5173", False),
        ("https://evil.github.io", False),
    ],
)
async def test_cors(client: httpx.AsyncClient, origin: str, allowed: bool) -> None:
    r = await client.post("/chaos/rate-limit", headers={"Origin": origin})
    assert (r.headers.get("access-control-allow-origin") == origin) is allowed
