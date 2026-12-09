"""
OpenTelemetry tracing setup for the Alstom PDF-to-DB pipeline.

Provides shared tracing helpers for the two pipeline agents:
  - trace_pdf_extraction  — called by email_agent after LLM field extraction
  - trace_db_insert       — called by inventory_agent after each DB insert

Usage:
    from tracing import get_tracer, trace_pdf_extraction, trace_db_insert
    tracer = get_tracer(__name__)
    with tracer.start_as_current_span("my-span") as span:
        ...
"""

import os
import logging
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.resources import Resource

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

_initialized = False

def _init_tracing():
    global _initialized
    if _initialized:
        return

    resource = Resource.create({"service.name": "alstom-pdf-processor"})
    provider = TracerProvider(resource=resource)

    # ── OTLP exporter (enabled when endpoint env var is set) ────────────────
    otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if otlp_endpoint:
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        provider.add_span_processor(
            BatchSpanProcessor(OTLPSpanExporter(endpoint=otlp_endpoint))
        )

    trace.set_tracer_provider(provider)
    _initialized = True


def get_tracer(name: str) -> trace.Tracer:
    """Return a tracer for the given module name."""
    _init_tracing()
    return trace.get_tracer(name)

