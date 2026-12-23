"""Every app metric, label value and bucket in docs/SLO.md's queries must exist in /metrics."""

import re
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.anyio

ROOT = Path(__file__).resolve().parent.parent
BLOCK = re.compile(r"```promql\n(.*?)```", re.S)
SELECTOR = re.compile(r"([a-zA-Z_:][\w:]*)\{([^}]*)\}")
# A metric name has an underscore and, unlike a function, no "(" after it.
NAME = re.compile(r"\b[a-zA-Z:]\w*_\w*\b(?!\s*\()")
MATCHER = re.compile(r'(\w+)\s*(=~|!~|!=|=)\s*"([^"]*)"')
SAMPLE = re.compile(r"^([a-zA-Z_:][\w:]*)(?:\{(.*)\})? ", re.M)
LABEL = re.compile(r'(\w+)="([^"]*)"')
OUTSIDE_THE_APP = {"probe_success", "up"}  # from the prober and from Prometheus itself


def unknown_series(doc: str, metrics: str) -> list[str]:
    """What the promql blocks of `doc` ask for that the /metrics text doesn't have."""
    samples = [(m[1], dict(LABEL.findall(m[2] or ""))) for m in SAMPLE.finditer(metrics)]
    known = {name for name, _ in samples} | OUTSIDE_THE_APP
    unknown = []
    for block in BLOCK.findall(doc):
        unknown += [n for n in NAME.findall(re.sub(r"\{[^}]*\}", "", block)) if n not in known]
        for name, matchers in SELECTOR.findall(block):
            if name in OUTSIDE_THE_APP:
                continue
            exact = {k: v for k, op, v in MATCHER.findall(matchers) if op == "="}
            names = {k for k, _, _ in MATCHER.findall(matchers)}
            if not any(
                sample == name and names <= labels.keys() and exact.items() <= labels.items()
                for sample, labels in samples
            ):
                unknown.append(f"{name}{{{matchers}}}")
    return unknown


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
    doc = (ROOT / "docs/SLO.md").read_text()
    assert SELECTOR.findall(doc)
    assert unknown_series(doc, text) == []


@pytest.mark.parametrize(
    ("query", "unknown"),
    [
        ("sum(rate(app_requests_total[5m]))", []),
        ('sum by (le) (rate(app_requests_total{route="/a"}[5m]))', []),
        ("sum(rate(app_no_such_total[5m]))", ["app_no_such_total"]),  # no braces
        ('app_requests_total{route="/b"}', ['app_requests_total{route="/b"}']),
        ('app_requests_total{le="0.3"}', ['app_requests_total{le="0.3"}']),
    ],
)
def test_the_check_notices_a_wrong_query(query: str, unknown: list[str]) -> None:
    doc = f"```promql\n{query}\n```"
    assert unknown_series(doc, 'app_requests_total{route="/a"} 1.0\n') == unknown
