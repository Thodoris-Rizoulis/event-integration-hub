"""OpenTelemetry setup and W3C trace-context propagation helpers.

Tracing is on when OTEL_EXPORTER_OTLP_ENDPOINT is set (e.g. http://jaeger:4318) and OTEL_SDK_DISABLED is not "true".
"""

import logging
import os
from collections.abc import Mapping

from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.instrumentation.utils import suppress_instrumentation

# Background chatter (health checks, the relay's polling query, quiet polls) would otherwise create a root
# trace every few hundred ms. Inside `quiet()`, auto-instrumentation (asyncpg, httpx) records nothing; spans we
# start explicitly from an event's context are unaffected.
quiet = suppress_instrumentation

log = logging.getLogger(__name__)
_configured = False


def setup_telemetry(service_name: str) -> None:
    global _configured
    if _configured:
        return
    _configured = True
    if os.getenv("OTEL_SDK_DISABLED", "").lower() == "true" or not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        log.info("tracing disabled (no OTEL_EXPORTER_OTLP_ENDPOINT)")
        return

    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    AsyncPGInstrumentor().instrument()
    # Outgoing HTTP (ERP, Gmail): a client span per call, and traceparent sent along.
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    HTTPXClientInstrumentor().instrument()
    log.info("tracing enabled for %s", service_name)


def shutdown_telemetry() -> None:
    provider = trace.get_tracer_provider()
    if hasattr(provider, "shutdown"):
        provider.shutdown()


def current_trace_headers() -> dict[str, str]:
    """Serialize the active span context (traceparent/tracestate) so it can be stored in the outbox."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


def context_from_headers(headers: Mapping[str, str]) -> Context:
    return propagate.extract(dict(headers))


def kafka_headers(carrier: Mapping[str, str]) -> list[tuple[str, bytes]]:
    return [(k, v.encode()) for k, v in carrier.items()]


def headers_from_kafka(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    return {k: v.decode() for k, v in (headers or []) if v is not None}
