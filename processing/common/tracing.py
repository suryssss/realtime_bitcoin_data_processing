import logging
import os
from contextlib import contextmanager
from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.propagate import extract, inject
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

logger = logging.getLogger("marketpulse-otel")

_TRACING_CONFIGURED = False


def init_tracing(service_name: str) -> trace.Tracer:
    """Configure OpenTelemetry OTLP gRPC tracing when OTEL_EXPORTER_OTLP_ENDPOINT is set."""
    global _TRACING_CONFIGURED
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()

    if endpoint and not _TRACING_CONFIGURED:
        try:
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
                OTLPSpanExporter,
            )

            resource = Resource.create({"service.name": service_name})
            provider = TracerProvider(resource=resource)
            exporter = OTLPSpanExporter(endpoint=endpoint, insecure=True)
            provider.add_span_processor(BatchSpanProcessor(exporter))
            trace.set_tracer_provider(provider)
            _TRACING_CONFIGURED = True
            logger.info("OpenTelemetry tracing enabled | service=%s | endpoint=%s", service_name, endpoint)
        except Exception as exc:
            logger.warning("Failed to initialize OpenTelemetry exporter (%s); using no-op tracer", exc)

    return trace.get_tracer(service_name)


def inject_trace_headers(headers: list[tuple[str, str | bytes]] | None = None) -> list[tuple[str, str]]:
    """Inject W3C traceparent/tracestate headers for Kafka message propagation."""
    carrier: dict[str, str] = {}
    inject(carrier)
    merged: list[tuple[str, str]] = []
    if headers:
        for k, v in headers:
            merged.append((k, v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v)))
    for k, v in carrier.items():
        merged.append((k, v))
    return merged


def extract_trace_context(kafka_headers: list[tuple[str, bytes | str | None]] | None) -> Context | None:
    """Extract W3C trace context from confluent-kafka message headers."""
    if not kafka_headers:
        return None
    carrier: dict[str, str] = {}
    for key, val in kafka_headers:
        if val is None:
            continue
        carrier[key] = val.decode("utf-8", errors="replace") if isinstance(val, bytes) else str(val)
    if not carrier:
        return None
    return extract(carrier)


@contextmanager
def start_linked_consumer_span(
    tracer: trace.Tracer,
    name: str,
    msg_headers: list[tuple[str, bytes | str | None]] | None = None,
    attributes: dict[str, Any] | None = None,
):
    """Start a consumer span linked to an upstream Kafka message's trace context if present."""
    parent_ctx = extract_trace_context(msg_headers)
    with tracer.start_as_current_span(name, context=parent_ctx, attributes=attributes or {}) as span:
        yield span

