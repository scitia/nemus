"""Observability hooks for Nemus process graphs.

Standard-library structured logging is always available via
``nemus.observability``. Optional integrations live in dedicated modules to
preserve zero-overhead imports:

- ``nemus.observability.tracing.OpenTelemetryHooks`` (extra ``nemus[otel]``)
- ``nemus.observability.metrics.PrometheusHooks`` (extra ``nemus[prometheus]``)
"""

from nemus.observability.logging import (
    StructuredLoggingHooks,
    current_execution_id,
    current_flow_name,
    current_node_name,
    get_logging_context,
)

__all__ = [
    "StructuredLoggingHooks",
    "current_execution_id",
    "current_flow_name",
    "current_node_name",
    "get_logging_context",
]
