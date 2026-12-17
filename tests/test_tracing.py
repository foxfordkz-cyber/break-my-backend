import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from chaos_api.main import Settings, create_app
from chaos_api.tracing import make_tracer_provider

from conftest import FakeClock, client_for

pytestmark = pytest.mark.anyio


@pytest.fixture
def spans() -> InMemorySpanExporter:
    return InMemorySpanExporter()


@pytest.fixture
async def traced(spans: InMemorySpanExporter, clock: FakeClock) -> AsyncIterator[httpx.AsyncClient]:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(spans))
    app = create_app(replace(Settings(trust_proxy=False), stream_interval_s=0), clock, provider)
    async with client_for(app) as c:
        yield c


def named(spans: InMemorySpanExporter, name: str) -> list[ReadableSpan]:
    return [s for s in spans.get_finished_spans() if s.name == name]


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("POST", "/chaos/rate-limit", None),
        ("POST", "/chaos/upstream", {"fail": False}),
        ("POST", "/chaos/query", {"name": "lamp"}),
        ("GET", "/chaos/metrics/stream", None),
    ],
)
async def test_each_chaos_endpoint_gets_a_server_span(
    traced: httpx.AsyncClient,
    spans: InMemorySpanExporter,
    clock: FakeClock,
    method: str,
    path: str,
    body: dict[str, object] | None,
) -> None:
    clock.step = 100  # lets the SSE stream end at its first clock check
    r = await traced.request(method, path, json=body)
    (span,) = named(spans, f"{method} {path}")
    assert span.kind is SpanKind.SERVER
    assert span.attributes is not None
    assert span.attributes["http.route"] == path
    assert span.attributes["http.response.status_code"] == r.status_code


async def test_pay_charge_is_a_child_span_and_replays_have_none(
    traced: httpx.AsyncClient, spans: InMemorySpanExporter
) -> None:
    headers = {"Idempotency-Key": "trace-key-1"}
    await asyncio.gather(
        *(
            traced.post("/chaos/pay", json={"amount": 10, "currency": "KZT"}, headers=headers)
            for _ in range(5)
        )
    )
    servers = named(spans, "POST /chaos/pay")
    (charge,) = named(spans, "payment.charge")  # five requests, one charge
    assert len(servers) == 5
    assert charge.parent is not None
    assert charge.parent.span_id in {s.context.span_id for s in servers if s.context}
    replayed = [s.attributes["chaos.idempotency.replayed"] is True for s in servers if s.attributes]
    assert sorted(replayed) == [False, True, True, True, True]


async def test_failed_upstream_is_an_error_span_under_the_request(
    traced: httpx.AsyncClient, spans: InMemorySpanExporter
) -> None:
    assert (await traced.post("/chaos/upstream", json={"fail": True})).status_code == 502
    (call,) = named(spans, "upstream.call")
    (server,) = named(spans, "POST /chaos/upstream")
    assert call.kind is SpanKind.CLIENT
    assert call.parent is not None and server.context is not None
    assert call.parent.span_id == server.context.span_id
    assert call.status.status_code is StatusCode.ERROR
    assert [e.name for e in call.events] == ["exception"]
    assert server.status.status_code is StatusCode.ERROR  # 502 is a server error


async def test_open_breaker_has_no_upstream_span(
    traced: httpx.AsyncClient, spans: InMemorySpanExporter
) -> None:
    for _ in range(3):
        await traced.post("/chaos/upstream", json={"fail": True})
    spans.clear()
    assert (await traced.post("/chaos/upstream", json={"fail": False})).status_code == 503
    assert named(spans, "upstream.call") == []  # fail fast: the upstream was not called
    (server,) = named(spans, "POST /chaos/upstream")
    assert server.attributes is not None
    assert server.attributes["chaos.breaker.state"] == "open"


async def test_incoming_traceparent_is_continued(
    traced: httpx.AsyncClient, spans: InMemorySpanExporter
) -> None:
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    headers = {"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"}
    await traced.post("/chaos/rate-limit", headers=headers)
    (span,) = named(spans, "POST /chaos/rate-limit")
    assert span.context is not None
    assert format(span.context.trace_id, "032x") == trace_id


async def test_tracing_is_off_by_default() -> None:
    assert Settings().traces_exporter == "none"
    assert isinstance(make_tracer_provider("none"), trace.NoOpTracerProvider)


def test_console_and_otlp_exporters_can_be_chosen() -> None:
    console = make_tracer_provider("console")
    assert isinstance(console, TracerProvider)
    processor = console._active_span_processor._span_processors[0]
    assert isinstance(processor, SimpleSpanProcessor)
    assert isinstance(processor.span_exporter, ConsoleSpanExporter)
    otlp = make_tracer_provider("otlp")  # builds the exporter; nothing is sent yet
    assert isinstance(otlp, TracerProvider)
    otlp.shutdown()
    with pytest.raises(ValueError, match="none, console or otlp"):
        make_tracer_provider("jaeger")
