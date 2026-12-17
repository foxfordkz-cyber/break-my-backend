import json

import pytest

from chaos_api.clock import FakeClock
from chaos_api.telemetry import Metrics, percentile

pytestmark = pytest.mark.anyio


def parse_sse(text: str) -> list[dict]:
    events = []
    for block in text.strip().split("\n\n"):
        fields = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line)
        if fields.get("event") == "metrics":
            events.append(json.loads(fields["data"]))
    return events


def test_percentile_nearest_rank():
    values = sorted(float(v) for v in range(1, 101))
    assert percentile(values, 50) == 50
    assert percentile(values, 95) == 95
    assert percentile([], 95) is None


def test_window_and_error_rate():
    clock = FakeClock()
    m = Metrics(clock, window_s=60)
    for status in (200, 200, 429, 502):
        m.record(status, 10.0)
    snap = m.snapshot()
    assert snap["status_counts"] == {"2xx": 2, "3xx": 0, "4xx": 1, "5xx": 1}
    assert snap["error_rate"] == 0.25
    assert snap["rate_limited"] == 1
    clock.advance(61)
    assert m.snapshot()["window_requests"] == 0
    assert m.snapshot()["requests_total"] == 4


async def test_stream_sends_metrics_events(client):
    for _ in range(6):
        await client.post("/chaos/rate-limit")
    for _ in range(3):
        await client.post("/chaos/upstream", json={"failure_rate": 1.0, "latency_ms": 0})
    r = await client.get("/chaos/metrics/stream", params={"max_events": 2, "session": "test-session-1"})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    assert r.text.startswith("retry: 3000")
    events = parse_sse(r.text)
    assert len(events) == 2
    snap = events[0]
    assert snap["requests_total"] == 9
    assert snap["rate_limited"] == 1
    assert snap["status_counts"]["5xx"] == 3
    assert snap["p95_ms"] is not None
    assert snap["circuit"]["state"] == "open"


async def test_stream_limit_per_ip(make_client):
    async with make_client(streams_per_ip=0) as c:
        r = await c.get("/chaos/metrics/stream", params={"max_events": 1})
        assert r.status_code == 429


async def test_bad_max_events_is_422(client):
    r = await client.get("/chaos/metrics/stream", params={"max_events": 0})
    assert r.status_code == 422
