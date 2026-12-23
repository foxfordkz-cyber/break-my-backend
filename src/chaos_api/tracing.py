"""OpenTelemetry tracing: one server span per request, child spans for the simulated upstream.

OTEL_TRACES_EXPORTER picks where spans go: `none` (default), `console` for local
development, or `otlp`, which sends to OTEL_EXPORTER_OTLP_ENDPOINT (default
http://localhost:4318). No vendor account is involved in any of them.
"""

from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from starlette.types import ASGIApp, Message, Receive, Scope, Send


def make_tracer_provider(exporter: str) -> trace.TracerProvider:
    if exporter == "none":
        return trace.NoOpTracerProvider()
    # Imported here so the default path never loads the SDK.
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import (
        BatchSpanProcessor,
        ConsoleSpanExporter,
        SimpleSpanProcessor,
    )

    provider = TracerProvider(resource=Resource.create({"service.name": "break-my-backend"}))
    if exporter == "console":
        provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
    elif exporter == "otlp":
        # Imported only here: it also loads protobuf and an HTTP client.
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    else:
        raise ValueError(f"OTEL_TRACES_EXPORTER must be none, console or otlp, not {exporter!r}")
    return provider


class TraceRequests:
    """Pure ASGI middleware. The span is named after the route template, not the raw path."""

    def __init__(self, app: ASGIApp, tracer: trace.Tracer) -> None:
        self.app = app
        self.tracer = tracer
        self.propagator = TraceContextTextMapPropagator()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        method = scope["method"]
        # A caller that sends `traceparent` gets this request inside its own trace. `baggage`
        # and `tracestate` are not read: OpenTelemetry logs malformed entries of both, so a
        # visitor could fill the log with text of their choice.
        parent = dict(scope["headers"]).get(b"traceparent", b"").decode("latin-1")
        context = self.propagator.extract({"traceparent": parent})
        with self.tracer.start_as_current_span(
            method, context=context, kind=SpanKind.SERVER
        ) as span:
            span.set_attribute("http.request.method", method)

            async def send_traced(message: Message) -> None:
                if message["type"] == "http.response.start":
                    status = message["status"]
                    span.set_attribute("http.response.status_code", status)
                    if status >= 500:
                        span.set_status(Status(StatusCode.ERROR))
                await send(message)

            try:
                await self.app(scope, receive, send_traced)
            finally:
                route = getattr(scope.get("route"), "path", None)
                if route:
                    span.set_attribute("http.route", route)
                    span.update_name(f"{method} {route}")
