"""SSE slots come back after every way a stream can end, and the gauge counts live streams.

Two layers, both local only:

- A real uvicorn server on 127.0.0.1 in this process, with one stream slot, a fake clock
  and a raw TCP client, so the test decides exactly when a connection reads or drops.
- The app called directly over ASGI with a `send` that blocks, for the disconnects that
  need a write to be in flight. Uvicorn reports ASGI spec 2.3, so that is the Starlette
  code path these tests take; 2.4 is checked too.

No fixed sleeps: every wait polls a condition and fails after WAIT_S seconds.
"""

import asyncio
import json
import re
import socket
import struct
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from typing import Any

import pytest
import uvicorn
from fastapi import FastAPI
from starlette.requests import ClientDisconnect
from starlette.types import Message

from chaos_api.main import Chaos

from conftest import FakeClock

pytestmark = pytest.mark.anyio

WAIT_S = 5.0
STREAM = "/chaos/metrics/stream"


async def wait_until(condition: Callable[[], bool], what: str) -> None:
    try:
        async with asyncio.timeout(WAIT_S):
            # The conditions are state inside uvicorn and the app, which offer no event to await.
            while not condition():  # noqa: ASYNC110
                await asyncio.sleep(0.005)
    except TimeoutError:
        raise AssertionError(f"{what} within {WAIT_S:g}s") from None


@pytest.fixture
def one_slot_app(make_app: Callable[..., FastAPI]) -> Callable[..., FastAPI]:
    # stream_interval_s is huge, so after its first event a stream parks in asyncio.sleep
    # and nothing more happens until the test acts.
    return partial(make_app, max_streams=1, stream_interval_s=3600)


@dataclass
class Server:
    port: int
    chaos: Chaos

    async def settled(self) -> None:
        """Every slot free, the gauge at 0 and no connection or stream task left running."""
        await wait_until(lambda: not self.chaos.streams, "stream slot not freed")
        await wait_until(lambda: not request_tasks(), "request task left running")
        assert await self.active_streams_metric() == 0

    async def connect(self) -> "Conn":
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        return Conn(reader, writer)

    async def get(self, path: str) -> tuple[int, dict[str, str], bytes]:
        conn = await self.connect()
        try:
            conn.send_get(path, keep_alive=False)
            status, headers = await conn.read_head()
            async with asyncio.timeout(WAIT_S):
                body = await conn.reader.read()
            return status, headers, body
        finally:
            conn.writer.close()

    async def active_streams_metric(self) -> float:
        _, _, body = await self.get("/metrics")
        match = re.search(r"^chaos_active_streams (\S+)$", body.decode(), re.MULTILINE)
        assert match, "chaos_active_streams missing from /metrics"
        return float(match[1])


@dataclass
class Conn:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter

    def send_get(self, path: str, keep_alive: bool = True) -> None:
        connection = "keep-alive" if keep_alive else "close"
        self.writer.write(
            f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: {connection}\r\n\r\n".encode()
        )

    async def read_head(self) -> tuple[int, dict[str, str]]:
        async with asyncio.timeout(WAIT_S):
            raw = await self.reader.readuntil(b"\r\n\r\n")
        lines = raw.decode().split("\r\n")
        headers = dict(line.split(": ", 1) for line in lines[1:] if line)
        return int(lines[0].split()[1]), {k.lower(): v for k, v in headers.items()}

    async def read_event(self) -> tuple[str, dict[str, Any]]:
        """One SSE event out of the chunked body."""
        async with asyncio.timeout(WAIT_S):
            size = int((await self.reader.readuntil(b"\r\n")).strip(), 16)
            chunk = await self.reader.readexactly(size + 2)
        fields = dict(line.split(": ", 1) for line in chunk.decode().strip().split("\n"))
        return fields["event"], json.loads(fields["data"])

    def drop(self) -> None:
        """Hang up with a TCP reset, like a browser tab being killed."""
        sock = self.writer.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.writer.transport.abort()

    def close(self) -> None:
        """Hang up politely (FIN), like EventSource.close()."""
        self.writer.close()


def request_tasks() -> list[asyncio.Task[Any]]:
    """Uvicorn runs each request, a stream included, in a task around `run_asgi`."""
    return [
        t
        for t in asyncio.all_tasks()
        if not t.done() and "run_asgi" in getattr(t.get_coro(), "__qualname__", "")
    ]


@asynccontextmanager
async def serve(app: FastAPI) -> AsyncIterator[Server]:
    """Run uvicorn for `app` on a free loopback port inside this event loop."""
    config = uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="off")
    srv = uvicorn.Server(config)
    task = asyncio.create_task(srv.serve())
    try:
        await wait_until(lambda: srv.started, "uvicorn did not start")
        port = srv.servers[0].sockets[0].getsockname()[1]
        yield Server(port, app.state.chaos)
    finally:
        srv.should_exit = True
        async with asyncio.timeout(WAIT_S):
            await task


@pytest.fixture
async def server(one_slot_app: Callable[..., FastAPI]) -> AsyncIterator[Server]:
    async with serve(one_slot_app()) as s:
        yield s


async def test_single_stream_holds_the_only_slot_and_the_gauge_says_so(server: Server) -> None:
    assert await server.active_streams_metric() == 0
    conn = await server.connect()
    conn.send_get(STREAM)
    status, headers = await conn.read_head()
    assert status == 200
    assert headers["content-type"].startswith("text/event-stream")
    event, data = await conn.read_event()
    assert (event, data["open_streams"]) == ("metrics", 1)
    assert await server.active_streams_metric() == 1
    assert len(request_tasks()) == 1  # the open stream is visible to settled()

    status, headers, _ = await server.get(STREAM)  # the cap is 1
    assert (status, headers["retry-after"]) == (503, "60")

    conn.close()
    await server.settled()


@pytest.mark.parametrize("hang_up", [Conn.drop, Conn.close], ids=["reset", "fin"])
async def test_dropped_after_first_event_frees_the_slot_for_a_reconnect(
    server: Server, hang_up: Callable[[Conn], None]
) -> None:
    conn = await server.connect()
    conn.send_get(STREAM)
    await conn.read_head()
    await conn.read_event()
    hang_up(conn)
    await server.settled()

    again = await server.connect()  # the one slot is usable again
    again.send_get(STREAM)
    assert (await again.read_head())[0] == 200
    assert (await again.read_event())[1]["open_streams"] == 1
    again.close()
    await server.settled()


async def test_dropped_before_reading_anything_frees_the_slot(server: Server) -> None:
    conn = await server.connect()
    conn.send_get(STREAM)
    await wait_until(lambda: len(server.chaos.streams) == 1, "stream never opened")
    conn.drop()  # nothing read: not even the status line
    await server.settled()


async def test_ttl_ends_the_stream_frees_the_slot_and_a_new_one_opens(
    one_slot_app: Callable[..., FastAPI], clock: FakeClock
) -> None:
    async with serve(one_slot_app(stream_interval_s=0)) as server:
        for _ in range(2):  # second round: the slot the TTL freed is usable
            clock.step = 20  # every clock read moves 20 s, TTL is 60 s
            status, _, body = await server.get(STREAM)
            clock.step = 0
            assert status == 200
            assert b"event: metrics" in body
            assert b"event: bye" in body
            assert server.chaos.streams == {}
        await server.settled()


# --- disconnects while a write is in flight (ASGI level, deterministic) --------------------


def stream_scope(spec_version: str) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec_version},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": STREAM,
        "raw_path": STREAM.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"127.0.0.1")],
        "client": ("127.0.0.1", 50000),
        "server": ("127.0.0.1", 8000),
    }


@pytest.mark.parametrize(
    "stuck_on",
    ["http.response.start", "http.response.body"],
    ids=["before-first-event", "after-first-event"],
)
async def test_disconnect_during_a_stuck_write_frees_the_slot_at_once(
    one_slot_app: Callable[..., FastAPI], stuck_on: str
) -> None:
    # The client vanishes while the server is still writing to it (a full socket buffer).
    # Before the fix: on the headers the generator never started, so its `finally` never
    # ran and the slot stayed taken until the TTL; on a body chunk it was freed only
    # whenever the garbage collector got round to the suspended generator.
    app = one_slot_app()
    chaos: Chaos = app.state.chaos
    writing, gone = asyncio.Event(), asyncio.Event()
    sent: list[str] = []

    async def receive() -> Message:
        await gone.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        sent.append(message["type"])
        if message["type"] == stuck_on:
            writing.set()
            await asyncio.Event().wait()  # this write never completes

    call = asyncio.create_task(app(stream_scope("2.3"), receive, send))
    await wait_until(writing.is_set, "write never started")
    assert len(chaos.streams) == 1
    gone.set()
    async with asyncio.timeout(WAIT_S):
        await call
    assert chaos.streams == {}  # no garbage collection, no extra loop turn needed
    assert sent.count("http.response.body") == (stuck_on == "http.response.body")


@pytest.mark.parametrize("spec_version", ["2.3", "2.4"])
@pytest.mark.parametrize(
    "stuck_on",
    ["http.response.start", "http.response.body"],
    ids=["before-first-event", "after-first-event"],
)
async def test_a_client_that_never_reads_cannot_outlive_the_ttl(
    make_app: Callable[..., FastAPI], stuck_on: str, spec_version: str
) -> None:
    # The client stays connected but reads nothing, so the write never completes and the
    # generator never gets back to its own deadline check. Its slot was given away after the TTL
    # while the stream ran on: every minute 20 more streams, far above the cap.
    app = make_app(stream_ttl_s=0.05, stream_write_grace_s=0.05)
    sent: list[str] = []

    async def receive() -> Message:
        await asyncio.Event().wait()  # never disconnects
        raise AssertionError("unreachable")

    async def send(message: Message) -> None:
        sent.append(message["type"])
        if message["type"] == stuck_on:
            await asyncio.Event().wait()  # this write never completes

    async with asyncio.timeout(WAIT_S):
        await app(stream_scope(spec_version), receive, send)
    assert sent[-1] == stuck_on
    assert app.state.chaos.streams == {}


async def test_disconnect_before_headers_frees_the_slot_on_asgi_2_4(
    one_slot_app: Callable[..., FastAPI],
) -> None:
    # Servers on ASGI 2.4 report a gone client as OSError from send().
    app = one_slot_app()
    chaos: Chaos = app.state.chaos

    async def receive() -> Message:
        raise AssertionError("not called on 2.4")

    async def send(message: Message) -> None:
        raise OSError("client gone")

    with pytest.raises(ClientDisconnect):
        async with asyncio.timeout(WAIT_S):
            await app(stream_scope("2.4"), receive, send)
    assert chaos.streams == {}


async def test_disconnect_while_reading_state_frees_the_slot(
    one_slot_app: Callable[..., FastAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    # With Redis every event waits for the state store, so a client can leave in the middle
    # of that wait. A stalled store must not keep the slot either.
    app = one_slot_app()
    chaos: Chaos = app.state.chaos
    reading, gone = asyncio.Event(), asyncio.Event()

    async def stalled() -> int:
        reading.set()
        await asyncio.Event().wait()
        raise AssertionError("never answers")

    monkeypatch.setattr(chaos.limiter, "size", stalled)

    async def receive() -> Message:
        await gone.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        assert message["type"] == "http.response.start"  # no event was ever ready

    call = asyncio.create_task(app(stream_scope("2.3"), receive, send))
    await wait_until(reading.is_set, "state never read")
    assert len(chaos.streams) == 1
    gone.set()
    async with asyncio.timeout(WAIT_S):
        await call
    assert chaos.streams == {}


async def test_disconnect_racing_the_ttl_frees_the_slot_once(
    one_slot_app: Callable[..., FastAPI], clock: FakeClock
) -> None:
    # The deadline passes while the stream is parked, then the client goes before the
    # stream wakes to send `bye`. Either path may free the slot; it must end up free
    # exactly once, and a new stream must still get its own slot.
    app = one_slot_app()
    chaos: Chaos = app.state.chaos
    first_event, gone = asyncio.Event(), asyncio.Event()

    async def receive() -> Message:
        await gone.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.body":
            first_event.set()

    call = asyncio.create_task(app(stream_scope("2.3"), receive, send))
    await wait_until(first_event.is_set, "no first event")
    (old_id,) = chaos.streams
    clock.advance(61)  # past the 60 s TTL, the stream has not noticed yet

    # A new client arrives first: the expired slot is reclaimed and handed over.
    newcomer_started = asyncio.Event()

    async def newcomer_send(message: Message) -> None:
        if message["type"] == "http.response.body":
            newcomer_started.set()

    newcomer_gone = asyncio.Event()

    async def newcomer_receive() -> Message:
        await newcomer_gone.wait()
        return {"type": "http.disconnect"}

    newcomer = asyncio.create_task(app(stream_scope("2.3"), newcomer_receive, newcomer_send))
    await wait_until(newcomer_started.is_set, "newcomer did not get the reclaimed slot")
    (new_id,) = chaos.streams
    assert new_id != old_id

    gone.set()  # now the old client disconnects
    async with asyncio.timeout(WAIT_S):
        await call
    assert list(chaos.streams) == [new_id]  # the old stream did not free the new slot

    newcomer_gone.set()
    async with asyncio.timeout(WAIT_S):
        await newcomer
    assert chaos.streams == {}
