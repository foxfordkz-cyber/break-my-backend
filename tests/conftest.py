from __future__ import annotations

import dataclasses
from collections.abc import AsyncIterator, Callable

import httpx
import pytest

from chaos_api.clock import FakeClock
from chaos_api.config import Settings
from chaos_api.main import create_app

ORIGIN = "https://foxfordkz-cyber.github.io"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def make_settings(**overrides) -> Settings:
    base = Settings(
        trusted_proxy_hops=1,
        client_ip_header="",
        allowed_origins=(ORIGIN,),
        guard_capacity=1000,
        guard_refill_per_s=100.0,
        payment_processing_s=0.05,
        stream_interval_s=0.01,
        upstream_timeout_s=0.2,
    )
    return dataclasses.replace(base, **overrides)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def make_client(clock: FakeClock) -> Callable[..., httpx.AsyncClient]:
    clients: list[httpx.AsyncClient] = []

    def factory(**overrides) -> httpx.AsyncClient:
        app = create_app(make_settings(**overrides), clock=clock, seed=7)
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
            headers={"X-Chaos-Session": "test-session-1"},
        )
        client.app = app  # type: ignore[attr-defined]
        clients.append(client)
        return client

    yield factory


@pytest.fixture
async def client(make_client) -> AsyncIterator[httpx.AsyncClient]:
    async with make_client() as c:
        yield c
