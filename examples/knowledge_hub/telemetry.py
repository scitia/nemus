"""OpenTelemetry setup with optional Langfuse OTLP HTTP export."""

from __future__ import annotations

import base64
import os
from typing import Any

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SimpleSpanProcessor,
    SpanExporter,
)

from nemus.observability.tracing import OpenTelemetryHooks


def create_otel_hooks(
    *,
    service_name: str = "nemus-knowledge-hub",
    exporter: SpanExporter | None = None,
) -> tuple[OpenTelemetryHooks, TracerProvider]:
    """Create ``OpenTelemetryHooks`` wired to Langfuse OTLP or a custom exporter."""
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))

    if exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        langfuse_host = os.getenv("LANGFUSE_HOST", "").strip().rstrip("/")
        public_key = os.getenv("LANGFUSE_PUBLIC_KEY", "").strip()
        secret_key = os.getenv("LANGFUSE_SECRET_KEY", "").strip()
        otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()
        if langfuse_host and public_key and secret_key:
            auth = base64.b64encode(f"{public_key}:{secret_key}".encode()).decode(
                "ascii"
            )
            otlp = OTLPSpanExporter(
                endpoint=f"{langfuse_host}/api/public/otel/v1/traces",
                headers={"Authorization": f"Basic {auth}"},
            )
            provider.add_span_processor(BatchSpanProcessor(otlp))
        elif otlp_endpoint:
            otlp = OTLPSpanExporter(endpoint=otlp_endpoint)
            provider.add_span_processor(BatchSpanProcessor(otlp))

    tracer = provider.get_tracer(service_name)
    return OpenTelemetryHooks(tracer=tracer), provider


def attach_genai_span_attributes(
    *,
    model: str,
    input_tokens: int,
    output_tokens: int,
    prompt_preview: str,
    output_preview: str,
    extra: dict[str, Any] | None = None,
) -> None:
    """Attach OpenTelemetry GenAI + Langfuse attributes to the active node span."""
    span = trace.get_current_span()
    if not span.is_recording():
        return
    span.set_attribute("gen_ai.system", "openai_compatible")
    span.set_attribute("gen_ai.request.model", model)
    span.set_attribute("gen_ai.usage.input_tokens", input_tokens)
    span.set_attribute("gen_ai.usage.output_tokens", output_tokens)
    span.set_attribute("langfuse.observation.type", "generation")
    span.set_attribute("langfuse.observation.input", prompt_preview[:500])
    span.set_attribute("langfuse.observation.output", output_preview[:500])
    if extra:
        for k, v in extra.items():
            span.set_attribute(k, v)
