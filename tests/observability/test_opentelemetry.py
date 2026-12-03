"""OpenTelemetry tracing tests using real TracerProvider + InMemorySpanExporter."""

from __future__ import annotations

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import StatusCode

from nemus import (
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowEngine,
    FlowExecutionError,
    RetryPolicy,
    Way,
    WaypointContractType,
    waypoint,
)
from nemus.observability.tracing import OpenTelemetryHooks


def _make_tracer() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


@pytest.mark.asyncio
async def test_opentelemetry_nested_spans_branch_and_retry_events() -> None:
    provider, exporter = _make_tracer()
    otel_hooks = OpenTelemetryHooks(tracer=provider.get_tracer("nemus.test"))
    attempts = 0

    @waypoint(
        name="flaky_policy",
        contract_type=WaypointContractType.POLICY,
        retry=RetryPolicy(max_attempts=2, initial_delay_seconds=0.001, jitter=False),
    )
    async def flaky_policy(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient glitch")
        return x

    @waypoint(name="high_path", contract_type=WaypointContractType.DECISION)
    async def high_path(x: int, ctx: ExecutionContext[EmptyStore]) -> str:
        return f"HIGH:{x}"

    @waypoint(name="low_path", contract_type=WaypointContractType.DECISION)
    async def low_path(x: int, ctx: ExecutionContext[EmptyStore]) -> str:
        return f"LOW:{x}"

    flow = (
        Flow.builder(name="otel_demo")
        .start(flaky_policy, EmptyStore)
        .when(lambda v: v > 5, high_path, low_path, name="threshold_check")
        .build()
    )

    engine = FlowEngine(hooks=(otel_hooks,))
    result = await engine.run(flow, 10)
    assert result == "HIGH:10"

    spans = exporter.get_finished_spans()
    names = [s.name for s in spans]
    assert "nemus.flow.otel_demo" in names
    assert "nemus.node.flaky_policy" in names
    assert "nemus.node.threshold_check" in names
    assert "nemus.node.high_path" in names

    flow_span = next(s for s in spans if s.name == "nemus.flow.otel_demo")
    assert flow_span.status.status_code == StatusCode.OK
    assert flow_span.attributes is not None
    assert flow_span.attributes["nemus.flow.name"] == "otel_demo"

    # Verify parent-child linkage
    branch_span = next(s for s in spans if s.name == "nemus.node.threshold_check")
    assert branch_span.parent is not None
    assert branch_span.parent.span_id == flow_span.context.span_id
    assert branch_span.attributes is not None
    assert branch_span.attributes["nemus.branch.taken"] == "positive"

    # Retry event recorded
    all_event_names = [ev.name for s in spans for ev in s.events]
    assert "nemus.retry" in all_event_names


@pytest.mark.asyncio
async def test_opentelemetry_records_errors_compensations_and_side_effect_events() -> (
    None
):
    provider, exporter = _make_tracer()
    otel_hooks = OpenTelemetryHooks(tracer=provider.get_tracer("nemus.test"))

    @waypoint(
        name="reserve",
        compensate=lambda _i, _o, _c: None,
    )
    async def reserve(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x

    @waypoint(name="boom")
    async def boom(_x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        raise ValueError("downstream failure")

    flow = (
        Flow.builder(name="otel_saga")
        .start(reserve, EmptyStore)
        .emit(
            lambda _v, _c: (_ for _ in ()).throw(RuntimeError("emit boom")),
            name="bad_emit",
        )
        .then(boom)
        .build()
    )

    engine = FlowEngine(ExecutionOptions.wait_for_all(), hooks=(otel_hooks,))
    with pytest.raises(FlowExecutionError):
        await engine.run(flow, 1)

    spans = exporter.get_finished_spans()
    flow_span = next(s for s in spans if s.name == "nemus.flow.otel_saga")
    assert flow_span.status.status_code == StatusCode.ERROR

    comp_span = next(s for s in spans if s.name == "nemus.compensation.reserve")
    assert comp_span.status.status_code == StatusCode.OK
    assert comp_span.attributes is not None
    assert comp_span.attributes["nemus.compensation.status"] == "ok"

    event_names = [ev.name for ev in flow_span.events]
    assert "nemus.side_effect_error" in event_names

    # Verify parallel child spans link cleanly too
    @waypoint(name="p_left")
    def p_left(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    @waypoint(name="p_right")
    def p_right(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 2

    par_flow = (
        Flow.builder(name="otel_par")
        .start(Way.parallel(p_left, p_right), EmptyStore)
        .build()
    )
    exporter.clear()
    await engine.run(par_flow, 3)
    par_spans = exporter.get_finished_spans()
    par_names = {s.name for s in par_spans}
    assert {"nemus.flow.otel_par", "nemus.node.p_left", "nemus.node.p_right"}.issubset(
        par_names
    )
