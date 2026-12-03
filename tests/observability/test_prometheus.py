"""Prometheus metrics hook tests using an isolated CollectorRegistry."""

from __future__ import annotations

import pytest
from prometheus_client import CollectorRegistry

from nemus import (
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowEngine,
    FlowExecutionError,
    RetryPolicy,
    waypoint,
)
from nemus.observability.metrics import PrometheusHooks


@pytest.mark.asyncio
async def test_prometheus_records_all_seven_metrics_and_renders_exposition() -> None:
    registry = CollectorRegistry()
    prom = PrometheusHooks(registry=registry, namespace="nemus")

    attempts = 0

    @waypoint(
        name="step_retry",
        retry=RetryPolicy(max_attempts=2, initial_delay_seconds=0.001, jitter=False),
        compensate=lambda _i, _o, _c: None,
    )
    async def step_retry(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("retry me")
        return x + 1

    @waypoint(name="maybe_fail")
    async def maybe_fail(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        if x < 0:
            raise ValueError("negative")
        return x

    def failing_emit(_v: int, _c: ExecutionContext[EmptyStore]) -> None:
        raise RuntimeError("emit failed")

    flow = (
        Flow.builder(name="prom_flow")
        .start(step_retry, EmptyStore)
        .emit(failing_emit, name="bad_emit")
        .then(maybe_fail)
        .build()
    )

    engine = FlowEngine(ExecutionOptions.wait_for_all(), hooks=(prom,))

    # 1. Success run (with 1 retry + 1 side-effect error)
    assert await engine.run(flow, 5) == 6
    # 2. Failure run (triggers Saga compensation)
    with pytest.raises(FlowExecutionError):
        await engine.run(flow, -10)

    assert (
        registry.get_sample_value(
            "nemus_flow_executions_total", {"flow": "prom_flow", "status": "ok"}
        )
        == 1.0
    )
    assert (
        registry.get_sample_value(
            "nemus_flow_executions_total", {"flow": "prom_flow", "status": "error"}
        )
        == 1.0
    )
    assert (
        registry.get_sample_value(
            "nemus_node_retries_total", {"flow": "prom_flow", "node": "step_retry"}
        )
        == 1.0
    )
    assert (
        registry.get_sample_value(
            "nemus_compensations_total",
            {"flow": "prom_flow", "node": "step_retry", "status": "ok"},
        )
        == 1.0
    )
    assert (
        registry.get_sample_value(
            "nemus_side_effect_errors_total",
            {"flow": "prom_flow", "node": "bad_emit"},
        )
        == 2.0
    )

    payload, content_type = prom.render_latest()
    text = payload.decode("utf-8")
    assert "text/plain" in content_type
    assert "nemus_flow_executions_total" in text
    assert "nemus_flow_duration_seconds" in text
    assert "nemus_node_duration_seconds" in text
