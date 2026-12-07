"""Tests for Flow.override() and FlowTestHarness assertions."""

from __future__ import annotations

import pytest

from nemus import (
    EmptyStore,
    ExecutionContext,
    Flow,
    FlowDefinitionError,
    FlowEngine,
    FlowExecutionError,
    RetryPolicy,
    Way,
    waypoint,
)
from nemus.testing import FlowTestHarness


def _build_sample_flow() -> Flow[int, str, EmptyStore]:
    @waypoint(name="step_one", compensate=lambda _i, _o, _c: None)
    async def step_one(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x

    @waypoint(
        name="score_node",
        retry=RetryPolicy(max_attempts=2, initial_delay_seconds=0.001, jitter=False),
    )
    async def score_node(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x * 2

    @waypoint(name="high_handler")
    async def high_handler(
        pair: tuple[int, int], ctx: ExecutionContext[EmptyStore]
    ) -> str:
        return f"HIGH:{pair[0]}:{pair[1]}"

    @waypoint(name="low_handler")
    async def low_handler(
        pair: tuple[int, int], ctx: ExecutionContext[EmptyStore]
    ) -> str:
        return f"LOW:{pair[0]}:{pair[1]}"

    return (
        Flow.builder(name="harness_demo")
        .start(step_one, EmptyStore)
        .parallel(Way.from_waypoint(score_node), Way.identity(), name="par")
        .when(lambda pair: pair[0] >= 50, high_handler, low_handler, name="is_high")
        .emit(lambda _v, _c: None, name="audit_out")
        .build()
    )


@pytest.mark.asyncio
async def test_override_substitutes_nested_node_without_mutating_original() -> None:
    original = _build_sample_flow()

    # Override score_node (inside RetryNode inside ParallelNode) to force HIGH branch
    harness = FlowTestHarness(original).override("score_node", lambda _x, _c: 99)
    run = await harness.run(5)
    assert run.assert_succeeded() == "HIGH:99:5"
    run.assert_branch_taken("is_high", "positive")
    run.assert_node_executed("high_handler")
    run.assert_node_not_executed("low_handler")
    run.assert_no_side_effect_errors()

    # Original flow remains untouched and still takes LOW branch for input 5
    orig_out = await FlowEngine().run(original, 5)
    assert orig_out == "LOW:10:5"

    # Overriding a nonexistent node fails fast
    with pytest.raises(FlowDefinitionError, match="no matching node"):
        original.override("does_not_exist", lambda x, c: x)


@pytest.mark.asyncio
async def test_harness_captures_failure_retry_and_compensation_assertions() -> None:
    original = _build_sample_flow()
    calls = 0

    async def flaky_then_ok(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("first try fails")
        return 100

    async def fail_high(
        _pair: tuple[int, int], ctx: ExecutionContext[EmptyStore]
    ) -> str:
        raise ValueError("high handler failed")

    harness = (
        FlowTestHarness(original)
        .override("score_node", flaky_then_ok)
        .override("high_handler", fail_high)
    )
    run = await harness.run(1)
    assert run.succeeded is False
    run.assert_failed(FlowExecutionError)
    run.assert_retried("score_node", min_attempts=1)
    run.assert_compensated("step_one")

    # Assertion failure messages are raised clearly when expectations fail
    with pytest.raises(AssertionError):
        run.assert_succeeded()
    with pytest.raises(AssertionError):
        run.assert_node_executed("low_handler")
    with pytest.raises(AssertionError):
        run.assert_compensated("nonexistent")
    with pytest.raises(AssertionError):
        run.assert_failed(KeyError)
    with pytest.raises(AssertionError):
        run.assert_retried("score_node", min_attempts=5)
    with pytest.raises(AssertionError):
        run.assert_branch_taken("is_high", "negative")
    with pytest.raises(AssertionError):
        run.assert_branch_taken("missing_branch", "positive")

    # Exercise with_options, with_hooks, and emit override
    from nemus import BaseExecutionHooks, ExecutionOptions

    hook_events: list[str] = []

    class SpyHook(BaseExecutionHooks):
        def on_flow_end(
            self,
            flow_name: str,
            execution_id: str,
            result: object,
            duration_ms: float,
            context: ExecutionContext[object],
        ) -> None:
            hook_events.append(flow_name)

    emitted: list[str] = []
    custom_harness = (
        FlowTestHarness(original)
        .override("audit_out", lambda val, _c: emitted.append(str(val)))
        .with_options(ExecutionOptions.wait_for_all())
        .with_hooks(SpyHook())
    )
    assert custom_harness.flow.name == "harness_demo"
    ok_run = await custom_harness.run(2)
    assert ok_run.assert_succeeded() == "LOW:4:2"
    assert emitted == ["LOW:4:2"]
    assert hook_events == ["harness_demo"]
    with pytest.raises(AssertionError):
        ok_run.assert_failed()
    with pytest.raises(AssertionError):
        ok_run.assert_node_not_executed("low_handler")


@pytest.mark.asyncio
async def test_harness_with_timeout_and_typed_override_ergonomics() -> None:
    import asyncio

    from nemus import FlowTimeoutError

    original = _build_sample_flow()

    async def slow_step(x: int, _ctx: ExecutionContext[object]) -> int:
        await asyncio.sleep(1.0)
        return x

    run = await (
        FlowTestHarness(original)
        .override("step_one", slow_step)
        .with_timeout(0.03)
        .run(1)
    )
    run.assert_failed(FlowTimeoutError)
