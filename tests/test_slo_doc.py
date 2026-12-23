"""Every app metric, label value and bucket in docs/SLO.md's queries must exist in /metrics."""

import re
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.anyio

ROOT = Path(__file__).resolve().parent.parent
BLOCK = re.compile(r"```promql\n(.*?)```", re.S)
SELECTOR = re.compile(r"([a-zA-Z_:][\w:]*)\{([^}]*)\}")
MATCHER = re.compile(r'(\w+)\s*(=~|!~|!=|=)\s*"([^"]*)"')
SAMPLE = re.compile(r"^([a-zA-Z_:][\w:]*)(?:\{(.*)\})? ", re.M)
LABEL = re.compile(r'(\w+)="([^"]*)"')
OUTSIDE_THE_APP = {"probe_success", "up"}  # from the prober and from Prometheus itself


async def test_slo_queries_use_real_metrics(client: httpx.AsyncClient) -> None:
    # Traffic for every route the doc mentions, so their series exist.
    await client.get("/health")
    await client.post(
        "/chaos/pay",
        json={"amount": 1, "currency": "KZT"},
        headers={"Idempotency-Key": "slo-doc-1"},
    )
    for _ in range(6):
        await client.post("/chaos/rate-limit")
    text = (await client.get("/metrics")).text
    samples = [(m[1], dict(LABEL.findall(m[2] or ""))) for m in SAMPLE.finditer(text)]

    selectors = [
        s
        for block in BLOCK.findall((ROOT / "docs/SLO.md").read_text())
        for s in SELECTOR.findall(block)
    ]
    assert selectors
    for name, matchers in selectors:
        if name in OUTSIDE_THE_APP:
            continue
        exact = {k: v for k, op, v in MATCHER.findall(matchers) if op == "="}
        names = {k for k, _, _ in MATCHER.findall(matchers)}
        assert any(
            sample == name and names <= labels.keys() and exact.items() <= labels.items()
            for sample, labels in samples
        ), f"no series {name}{{{matchers}}} in /metrics"
