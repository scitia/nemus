"""OpenTelemetry tracing hooks for Nemus process graphs (extra: ``nemus[otel]``).

Emits a parent span ``nemus.flow.<flow_name>`` per flow run and nested child
spans ``nemus.node.<node_name>`` and ``nemus.compensation.<node_name>`` with
consistent ``nemus.*`` semantic attributes. Context propagates automatically
into concurrent ``parallel`` branches via OpenTelemetry's ``contextvars``
runtime context.
"""

from __future__ import annotations

import contextlib
from typing import Any

from nemus.flows.contracts import WaypointContractType
from nemus.flows.execution import ExecutionContext
from nemus.flows.hooks import BaseExecutionHooks

try:
    from opentelemetry import context as otel_context
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import Span, Status, StatusCode, Tracer
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "OpenTelemetry support requires 'nemus[otel]' (install opentelemetry-api)."
    ) from exc


class OpenTelemetryHooks(BaseExecutionHooks):
    """``ExecutionHooks`` implementation producing nested OpenTelemetry spans.

    Args:
        tracer_name: Instrumentation scope name used when acquiring a tracer
            from the global ``TracerProvider`` (ignored if ``tracer`` is given).
        tracer: Optional explicit OpenTelemetry ``Tracer`` instance.
    """

    def __init__(
        self,
        tracer_name: str = "nemus",
        *,
        tracer: Tracer | None = None,
    ) -> None:
        self._tracer: Tracer = tracer or otel_trace.get_tracer(tracer_name)
        self._flow_spans: dict[str, tuple[Span, Any]] = {}
        self._node_spans: dict[tuple[str, str], tuple[Span, Any]] = {}
        self._comp_spans: dict[tuple[str, str], tuple[Span, Any]] = {}

    @staticmethod
    def _safe_detach(token: Any) -> None:
        with contextlib.suppress(ValueError):
            otel_context.detach(token)

    def on_flow_start(
        self,
        flow_name: str,
        execution_id: str,
        input_data: Any,
        context: ExecutionContext[Any],
    ) -> None:
        """Start and attach the root ``nemus.flow.<name>`` span."""
        span = self._tracer.start_span(
            f"nemus.flow.{flow_name}",
            attributes={
                "nemus.flow.name": flow_name,
                "nemus.execution.id": execution_id,
            },
        )
        token = otel_context.attach(otel_trace.set_span_in_context(span))
        self._flow_spans[execution_id] = (span, token)

    def on_flow_end(
        self,
        flow_name: str,
        execution_id: str,
        result: Any,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Mark the root flow span as OK and end it."""
        entry = self._flow_spans.pop(execution_id, None)
        if entry is None:
            return
        span, token = entry
        span.set_attribute("nemus.flow.duration_ms", duration_ms)
        span.set_status(Status(StatusCode.OK))
        span.end()
        self._safe_detach(token)

    def on_flow_error(
        self,
        flow_name: str,
        execution_id: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Record the exception on the root flow span and mark it ERROR."""
        entry = self._flow_spans.pop(execution_id, None)
        if entry is None:
            return
        span, token = entry
        span.set_attribute("nemus.flow.duration_ms", duration_ms)
        if isinstance(error, Exception):
            span.record_exception(error)
        span.set_status(Status(StatusCode.ERROR, str(error)))
        span.end()
        self._safe_detach(token)

    def on_node_start(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        contract_type: WaypointContractType | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Start and attach a child span ``nemus.node.<node_name>``."""
        attrs: dict[str, Any] = {
            "nemus.flow.name": context.flow_name,
            "nemus.execution.id": context.execution_id,
            "nemus.node.id": node_id,
            "nemus.node.name": node_name,
            "nemus.node.kind": node_kind,
        }
        if contract_type is not None:
            attrs["nemus.contract.type"] = contract_type.value
        span = self._tracer.start_span(f"nemus.node.{node_name}", attributes=attrs)
        token = otel_context.attach(otel_trace.set_span_in_context(span))
        self._node_spans[(context.execution_id, node_id)] = (span, token)

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """Attach node extra attributes (e.g. ``branch``), mark OK, and end span."""
        entry = self._node_spans.pop((context.execution_id, node_id), None)
        if entry is None:
            return
        span, token = entry
        span.set_attribute("nemus.node.duration_ms", duration_ms)
        if "branch" in extra:
            span.set_attribute("nemus.branch.taken", str(extra["branch"]))
        span.set_status(Status(StatusCode.OK))
        span.end()
        self._safe_detach(token)

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Record node failure on the active node span and mark ERROR."""
        entry = self._node_spans.pop((context.execution_id, node_id), None)
        if entry is None:
            return
        span, token = entry
        span.set_attribute("nemus.node.duration_ms", duration_ms)
        if isinstance(error, Exception):
            span.record_exception(error)
        span.set_status(Status(StatusCode.ERROR, str(error)))
        span.end()
        self._safe_detach(token)

    def on_node_retry(
        self,
        node_id: str,
        node_name: str,
        attempt: int,
        delay_seconds: float,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Add a ``nemus.retry`` span event to the current active span."""
        active = otel_trace.get_current_span()
        active.add_event(
            "nemus.retry",
            attributes={
                "nemus.node.name": node_name,
                "nemus.retry.attempt": attempt,
                "nemus.retry.delay_seconds": delay_seconds,
                "nemus.error.message": str(error),
            },
        )

    def on_compensation_start(
        self,
        node_id: str,
        node_name: str,
        context: ExecutionContext[Any],
    ) -> None:
        """Start a child span for a Saga compensation step."""
        span = self._tracer.start_span(
            f"nemus.compensation.{node_name}",
            attributes={
                "nemus.flow.name": context.flow_name,
                "nemus.execution.id": context.execution_id,
                "nemus.node.name": node_name,
            },
        )
        token = otel_context.attach(otel_trace.set_span_in_context(span))
        self._comp_spans[(context.execution_id, node_id)] = (span, token)

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Finish the Saga compensation span with status OK or ERROR."""
        entry = self._comp_spans.pop((context.execution_id, node_id), None)
        if entry is None:
            return
        span, token = entry
        span.set_attribute("nemus.compensation.duration_ms", duration_ms)
        if error is None:
            span.set_attribute("nemus.compensation.status", "ok")
            span.set_status(Status(StatusCode.OK))
        else:
            span.set_attribute("nemus.compensation.status", "error")
            if isinstance(error, Exception):
                span.record_exception(error)
            span.set_status(Status(StatusCode.ERROR, str(error)))
        span.end()
        self._safe_detach(token)

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Record a side-effect failure event on the active or flow span."""
        entry = self._flow_spans.get(context.execution_id)
        target_span = entry[0] if entry else otel_trace.get_current_span()
        target_span.add_event(
            "nemus.side_effect_error",
            attributes={
                "nemus.node.name": node_name,
                "nemus.error.type": type(error).__name__,
                "nemus.error.message": str(error),
            },
        )


__all__ = ["OpenTelemetryHooks"]
