"""Prometheus metrics hooks for Nemus process graphs (extra: ``nemus[prometheus]``).

Records flow executions, latencies, per-node timings, retries, Saga
compensations, and side-effect errors into a Prometheus ``CollectorRegistry``
and exposes ``render_latest()`` for mounting on ``GET /metrics``.
"""

from __future__ import annotations

from typing import Any

from nemus.flows.execution import ExecutionContext
from nemus.flows.hooks import BaseExecutionHooks

try:
    from prometheus_client import (
        CONTENT_TYPE_LATEST,
        REGISTRY,
        CollectorRegistry,
        Counter,
        Histogram,
        generate_latest,
    )
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "Prometheus support requires 'nemus[prometheus]' (install prometheus-client)."
    ) from exc


class PrometheusHooks(BaseExecutionHooks):
    """``ExecutionHooks`` implementation exporting Prometheus counters & histograms.

    Metrics registered under ``namespace`` (default ``"nemus"``):

    - ``{namespace}_flow_executions_total{flow, status}``
    - ``{namespace}_flow_duration_seconds{flow}``
    - ``{namespace}_node_executions_total{flow, node, kind, status}``
    - ``{namespace}_node_duration_seconds{flow, node, kind}``
    - ``{namespace}_node_retries_total{flow, node}``
    - ``{namespace}_compensations_total{flow, node, status}``
    - ``{namespace}_side_effect_errors_total{flow, node}``

    Args:
        registry: Optional ``CollectorRegistry``. Pass a dedicated
            ``CollectorRegistry()`` in tests or multi-app processes to avoid
            metric name collisions on the global default registry.
        namespace: Metric name prefix (defaults to ``"nemus"``).
    """

    def __init__(
        self,
        *,
        registry: CollectorRegistry | None = None,
        namespace: str = "nemus",
    ) -> None:
        self.registry: CollectorRegistry = (
            registry if registry is not None else REGISTRY
        )
        self.namespace = namespace

        self.flow_executions = Counter(
            f"{namespace}_flow_executions_total",
            "Total number of Nemus flow executions",
            ["flow", "status"],
            registry=self.registry,
        )
        self.flow_duration = Histogram(
            f"{namespace}_flow_duration_seconds",
            "Duration of Nemus flow executions in seconds",
            ["flow"],
            registry=self.registry,
        )
        self.node_executions = Counter(
            f"{namespace}_node_executions_total",
            "Total number of Nemus node executions",
            ["flow", "node", "kind", "status"],
            registry=self.registry,
        )
        self.node_duration = Histogram(
            f"{namespace}_node_duration_seconds",
            "Duration of Nemus node executions in seconds",
            ["flow", "node", "kind"],
            registry=self.registry,
        )
        self.node_retries = Counter(
            f"{namespace}_node_retries_total",
            "Total number of Nemus node retry attempts",
            ["flow", "node"],
            registry=self.registry,
        )
        self.compensations = Counter(
            f"{namespace}_compensations_total",
            "Total number of Nemus Saga compensation executions",
            ["flow", "node", "status"],
            registry=self.registry,
        )
        self.side_effect_errors = Counter(
            f"{namespace}_side_effect_errors_total",
            "Total number of errors raised inside Nemus emit side effects",
            ["flow", "node"],
            registry=self.registry,
        )
        self._flow_exec_cache: dict[tuple[str, str], Any] = {}
        self._flow_dur_cache: dict[str, Any] = {}
        self._node_exec_cache: dict[tuple[str, str, str, str], Any] = {}
        self._node_dur_cache: dict[tuple[str, str, str], Any] = {}
        self._retry_cache: dict[tuple[str, str], Any] = {}
        self._comp_cache: dict[tuple[str, str, str], Any] = {}
        self._se_cache: dict[tuple[str, str], Any] = {}

    def on_flow_end(
        self,
        flow_name: str,
        execution_id: str,
        result: Any,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Increment flow success counter and observe flow duration."""
        key = (flow_name, "ok")
        counter = self._flow_exec_cache.get(key)
        if counter is None:
            counter = self.flow_executions.labels(flow=flow_name, status="ok")
            self._flow_exec_cache[key] = counter
        counter.inc()

        hist = self._flow_dur_cache.get(flow_name)
        if hist is None:
            hist = self.flow_duration.labels(flow=flow_name)
            self._flow_dur_cache[flow_name] = hist
        hist.observe(duration_ms / 1000.0)

    def on_flow_error(
        self,
        flow_name: str,
        execution_id: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Increment flow error counter and observe flow duration."""
        key = (flow_name, "error")
        counter = self._flow_exec_cache.get(key)
        if counter is None:
            counter = self.flow_executions.labels(flow=flow_name, status="error")
            self._flow_exec_cache[key] = counter
        counter.inc()

        hist = self._flow_dur_cache.get(flow_name)
        if hist is None:
            hist = self.flow_duration.labels(flow=flow_name)
            self._flow_dur_cache[flow_name] = hist
        hist.observe(duration_ms / 1000.0)

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """Increment node success counter and observe node duration."""
        flow_name = context.flow_name
        ekey = (flow_name, node_name, node_kind, "ok")
        counter = self._node_exec_cache.get(ekey)
        if counter is None:
            counter = self.node_executions.labels(
                flow=flow_name, node=node_name, kind=node_kind, status="ok"
            )
            self._node_exec_cache[ekey] = counter
        counter.inc()

        dkey = (flow_name, node_name, node_kind)
        hist = self._node_dur_cache.get(dkey)
        if hist is None:
            hist = self.node_duration.labels(
                flow=flow_name, node=node_name, kind=node_kind
            )
            self._node_dur_cache[dkey] = hist
        hist.observe(duration_ms / 1000.0)

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Increment node error counter and observe node duration."""
        flow_name = context.flow_name
        ekey = (flow_name, node_name, node_kind, "error")
        counter = self._node_exec_cache.get(ekey)
        if counter is None:
            counter = self.node_executions.labels(
                flow=flow_name, node=node_name, kind=node_kind, status="error"
            )
            self._node_exec_cache[ekey] = counter
        counter.inc()

        dkey = (flow_name, node_name, node_kind)
        hist = self._node_dur_cache.get(dkey)
        if hist is None:
            hist = self.node_duration.labels(
                flow=flow_name, node=node_name, kind=node_kind
            )
            self._node_dur_cache[dkey] = hist
        hist.observe(duration_ms / 1000.0)

    def on_node_retry(
        self,
        node_id: str,
        node_name: str,
        attempt: int,
        delay_seconds: float,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Increment node retry counter."""
        key = (context.flow_name, node_name)
        counter = self._retry_cache.get(key)
        if counter is None:
            counter = self.node_retries.labels(flow=context.flow_name, node=node_name)
            self._retry_cache[key] = counter
        counter.inc()

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Increment Saga compensation counter with status ``ok`` or ``error``."""
        status = "ok" if error is None else "error"
        key = (context.flow_name, node_name, status)
        counter = self._comp_cache.get(key)
        if counter is None:
            counter = self.compensations.labels(
                flow=context.flow_name, node=node_name, status=status
            )
            self._comp_cache[key] = counter
        counter.inc()

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Increment side-effect error counter."""
        key = (context.flow_name, node_name)
        counter = self._se_cache.get(key)
        if counter is None:
            counter = self.side_effect_errors.labels(
                flow=context.flow_name, node=node_name
            )
            self._se_cache[key] = counter
        counter.inc()

    def render_latest(self) -> tuple[bytes, str]:
        """Serialize the current metrics registry in Prometheus exposition format.

        Returns:
            Tuple of ``(payload_bytes, content_type)`` ready for HTTP responses.
        """
        payload: bytes = generate_latest(self.registry)
        return (payload, str(CONTENT_TYPE_LATEST))


__all__ = ["PrometheusHooks"]
