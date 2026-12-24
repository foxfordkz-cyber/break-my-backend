"""The uvicorn command in the Dockerfile, on a real server: some defences depend on its flags."""

import asyncio
import json
import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from uvicorn.main import main as uvicorn_cli

pytestmark = pytest.mark.anyio

DOCKERFILE = Path(__file__).resolve().parent.parent / "Dockerfile"


def docker_flags() -> dict[str, Any]:
    """The options of the command, parsed by uvicorn's own command line."""
    lines = DOCKERFILE.read_text(encoding="utf-8").splitlines()
    (cmd,) = [line.removeprefix("CMD ") for line in lines if line.startswith("CMD ")]
    words = shlex.split(json.loads(cmd)[-1].replace("${PORT}", "0"))
    server = next(i for i, word in enumerate(words) if word.endswith("/uvicorn"))
    return uvicorn_cli.make_context("uvicorn", words[server + 1 :]).params


async def test_a_forged_forwarded_for_does_not_get_a_new_bucket(
    make_app: Callable[..., FastAPI],
) -> None:
    # uvicorn believes X-Forwarded-For from 127.0.0.1 unless told otherwise, and puts it in place
    # of the peer address before the app runs. TRUST_PROXY was off and still every forged address
    # got five new tokens and its own payment keys, for everybody who came through this host.
    app = make_app(trust_proxy=False, client_ip_header="")
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=0,
        log_level="warning",
        lifespan="off",
        proxy_headers=docker_flags()["proxy_headers"],
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(5):
            while not server.started:  # noqa: ASYNC110 (uvicorn offers no event to await)
                await asyncio.sleep(0.005)
        port = server.servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as c:
            answers = [
                await c.post("/chaos/rate-limit", headers={"X-Forwarded-For": f"198.51.100.{host}"})
                for host in range(6)
            ]
    finally:
        server.should_exit = True
        async with asyncio.timeout(5):
            await task
    assert answers[0].json()["client_ip"] == "127.0.0.1"
    assert [r.status_code for r in answers] == [200] * 5 + [429]
