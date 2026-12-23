"""Two real uvicorn workers behind one port, hit with the same payment at the same time.

With STATE_BACKEND=memory each worker has its own store and its own locks, so a key can
be charged once per worker. With STATE_BACKEND=redis the claim is one SET NX in Redis.
"""

import asyncio
import os
import socket
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from redis import Redis as SyncRedis

from conftest import REDIS_URL

pytestmark = pytest.mark.anyio

KEYS = 40  # under the 50 live keys one client IP may hold
COPIES = 8
PAYMENT = {"amount": 5000, "currency": "KZT"}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


@pytest.fixture
def server(backend: str, tmp_path: Path) -> Iterator[str]:
    port = free_port()
    prefix = f"test:{uuid.uuid4().hex}:"
    env = {**os.environ, "STATE_BACKEND": backend, "REDIS_URL": REDIS_URL, "REDIS_PREFIX": prefix}
    cmd = [sys.executable, "-m", "uvicorn", "chaos_api.main:app", "--port", str(port)]
    log = tmp_path / "uvicorn.log"  # a file, not a pipe: a full pipe would block the workers
    with log.open("w") as out:
        proc = subprocess.Popen(
            [*cmd, "--workers", "2", "--no-access-log"], env=env, stdout=out, stderr=out
        )
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"{base}/health").status_code == 200:
                    break
            except httpx.TransportError:
                time.sleep(0.2)
        else:
            pytest.fail("uvicorn did not start")
        # Both workers log their startup; wait for the second one.
        deadline = time.monotonic() + 30
        while log.read_text().count("Application startup complete") < 2:
            assert proc.poll() is None, log.read_text()
            assert time.monotonic() < deadline, f"no second worker: {log.read_text()}"
            time.sleep(0.1)
        yield base
        assert "Traceback" not in log.read_text(), log.read_text()
    finally:
        if sys.platform == "win32":
            # terminate() ends only the parent here, and its two workers would run forever.
            tree = ["taskkill", "/F", "/T", "/PID", str(proc.pid)]
            subprocess.run(tree, capture_output=True, check=True)
        else:
            proc.terminate()
        proc.wait(10)
        if backend == "redis":
            with SyncRedis.from_url(REDIS_URL) as redis:
                keys = list(redis.scan_iter(match=f"{prefix}*"))
                if keys:
                    redis.delete(*keys)


async def charges_per_key(base: str) -> dict[str, Counter[int]]:
    keys = [f"workers-{uuid.uuid4().hex[:12]}" for _ in range(KEYS)]
    limits = httpx.Limits(max_connections=KEYS * COPIES)
    async with httpx.AsyncClient(base_url=base, limits=limits, timeout=30) as client:

        async def pay(key: str) -> httpx.Response:
            return await client.post("/chaos/pay", json=PAYMENT, headers={"Idempotency-Key": key})

        responses = await asyncio.gather(*(pay(k) for k in keys for _ in range(COPIES)))
    result: dict[str, Counter[int]] = {k: Counter() for k in keys}
    for i, r in enumerate(responses):
        result[keys[i // COPIES]][r.status_code] += 1
    return result


@pytest.mark.parametrize("backend", ["redis"], indirect=True)
async def test_two_workers_with_redis_charge_each_key_once(server: str) -> None:
    for counts in (await charges_per_key(server)).values():
        assert counts == {201: 1, 200: COPIES - 1}


@pytest.mark.parametrize("backend", ["memory"], indirect=True)
async def test_two_workers_with_memory_can_charge_a_key_twice(server: str) -> None:
    """The reason the memory backend must run with one worker, shown, not just claimed."""
    created = [counts[201] for counts in (await charges_per_key(server)).values()]
    assert max(created) == 2, f"no key reached both workers; 201s per key: {created}"


@pytest.mark.parametrize("backend", ["redis"], indirect=True)
async def test_two_workers_with_redis_share_one_rate_limit_bucket(server: str) -> None:
    async with httpx.AsyncClient(base_url=server, timeout=30) as client:
        responses = await asyncio.gather(*(client.post("/chaos/rate-limit") for _ in range(20)))
    statuses = Counter(r.status_code for r in responses)
    assert statuses[200] == 5
    assert statuses[429] == 15
