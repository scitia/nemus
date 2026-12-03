"""Reliability tests: RetryPolicy, timeouts, Saga LIFO rollback, and shutdown."""

from __future__ import annotations

import asyncio

import pytest

from nemus import (
    CompensationError,
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowDefinitionError,
    FlowEngine,
    FlowExecutionError,
    FlowTimeoutError,
    RetryPolicy,
    Way,
    Waypoint,
    waypoint,
)


def test_retry_policy_validation_and_delay_math() -> None:
    with pytest.raises(ValueError, match="max_attempts"):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match="initial_delay_seconds"):
        RetryPolicy(initial_delay_seconds=-1.0)
    with pytest.raises(ValueError, match="backoff_factor"):
        RetryPolicy(backoff_factor=0.5)
    with pytest.raises(ValueError, match="max_delay_seconds"):
        RetryPolicy(max_delay_seconds=-0.1)
    with pytest.raises(ValueError, match="retry_on"):
        RetryPolicy(retry_on=())

    policy = RetryPolicy(
        max_attempts=4,
        initial_delay_seconds=0.1,
        backoff_factor=2.0,
        max_delay_seconds=0.25,
        jitter=False,
    )
    assert policy.compute_delay(1) == pytest.approx(0.1)
    assert policy.compute_delay(2) == pytest.approx(0.2)
    assert policy.compute_delay(3) == pytest.approx(0.25)

    jittered = RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=1.0,
        backoff_factor=2.0,
        max_delay_seconds=5.0,
        jitter=True,
    )
    for _ in range(20):
        d = jittered.compute_delay(1)
        assert 0.5 <= d <= 1.0

    with pytest.raises(ValueError, match="attempt"):
        policy.compute_delay(0)


@pytest.mark.asyncio
async def test_retry_recovers_from_transient_error_and_respects_retry_on() -> None:
    class TransientError(RuntimeError):
        pass

    class FatalError(ValueError):
        pass

    attempts = 0

    @waypoint(
        name="flaky",
        retry=RetryPolicy(
            max_attempts=3,
            initial_delay_seconds=0.005,
            jitter=False,
            retry_on=(TransientError,),
        ),
    )
    async def flaky(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise TransientError(f"fail #{attempts}")
        return x * 10

    engine = FlowEngine()
    res = await engine.run_with_result(Way.from_waypoint(flaky), 4)
    assert res.output == 40
    assert attempts == 3
    retry_events = [e for e in res.trace.events if e.status == "retry"]
    assert len(retry_events) == 2

    # Non-matching exception propagates immediately without retrying
    fatal_attempts = 0

    @waypoint(
        name="fatal",
        retry=RetryPolicy(
            max_attempts=3,
            initial_delay_seconds=0.001,
            retry_on=(TransientError,),
        ),
    )
    async def fatal(_x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        nonlocal fatal_attempts
        fatal_attempts += 1
        raise FatalError("do not retry")

    with pytest.raises(FlowExecutionError, match="do not retry"):
        await engine.run(Way.from_waypoint(fatal), 1)
    assert fatal_attempts == 1


@pytest.mark.asyncio
async def test_node_and_global_timeouts() -> None:
    async def very_slow(_x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        await asyncio.sleep(1.0)
        return "late"

    with pytest.raises(FlowDefinitionError):
        Way.from_waypoint(very_slow).with_timeout(0)

    node_timed = Way.from_waypoint(very_slow, name="slow_node").with_timeout(0.02)
    engine = FlowEngine()
    with pytest.raises(FlowTimeoutError) as exc_info:
        await engine.run(node_timed, "x")
    assert exc_info.value.timeout_seconds == pytest.approx(0.02)
    assert exc_info.value.node_name == "slow_node"

    # Global ExecutionOptions timeout
    flow = Flow.builder(name="global_timeout_flow").start(very_slow, EmptyStore).build()
    with pytest.raises(FlowTimeoutError, match="global_timeout_flow"):
        await engine.run(flow, "x", options=ExecutionOptions(timeout_seconds=0.02))


@pytest.mark.asyncio
async def test_saga_lifo_compensation_order_and_skip_unexecuted() -> None:
    rollback_order: list[str] = []

    class StepA(Waypoint[str, str, EmptyStore]):
        async def handle(
            self, input_data: str, context: ExecutionContext[EmptyStore]
        ) -> str:
            return input_data + "-A"

        async def compensate(
            self,
            input_data: str,
            output_data: str,
            context: ExecutionContext[EmptyStore],
        ) -> None:
            rollback_order.append(f"A:{output_data}")

    class StepB(Waypoint[str, str, EmptyStore]):
        async def handle(
            self, input_data: str, context: ExecutionContext[EmptyStore]
        ) -> str:
            return input_data + "-B"

        def compensate(
            self,
            input_data: str,
            output_data: str,
            context: ExecutionContext[EmptyStore],
        ) -> None:
            rollback_order.append(f"B:{output_data}")

    async def step_c_wrapped(x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        return x + "-C"

    async def compensate_c(
        _in: str, out: str, ctx: ExecutionContext[EmptyStore]
    ) -> None:
        rollback_order.append(f"C:{out}")

    async def step_d_fails(_x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        raise RuntimeError("step D boom")

    flow = (
        Flow.builder(name="saga_flow")
        .start(StepA(), EmptyStore)
        .then(StepB())
        .then(
            Way.from_waypoint(step_c_wrapped, name="StepC").with_compensation(
                compensate_c, name="StepC"
            )
        )
        .then(Way.from_waypoint(step_d_fails, name="StepD"))
        .build()
    )

    engine = FlowEngine()
    with pytest.raises(FlowExecutionError, match="step D boom"):
        await engine.run(flow, "start")

    # Strict LIFO: C -> B -> A (and D never compensated because it failed)
    assert rollback_order == ["C:start-A-B-C", "B:start-A-B", "A:start-A"]

    # When run_compensations=False, no rollbacks execute
    rollback_order.clear()
    with pytest.raises(FlowExecutionError, match="step D boom"):
        await engine.run(
            flow,
            "start",
            options=ExecutionOptions(run_compensations=False),
        )
    assert rollback_order == []


@pytest.mark.asyncio
async def test_saga_compensation_error_preserves_root_and_runs_remaining() -> None:
    executed: list[str] = []

    @waypoint(
        name="step_1",
        compensate=lambda _i, _o, _c: executed.append("comp_1"),
    )
    async def step_1(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    def broken_comp(_i: int, _o: int, _c: ExecutionContext[EmptyStore]) -> None:
        executed.append("comp_2_attempt")
        raise RuntimeError("rollback 2 failed")

    @waypoint(name="step_2", compensate=broken_comp)
    async def step_2(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    @waypoint(name="step_3")
    async def step_3(_x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        raise ValueError("root business failure")

    flow = (
        Flow.builder(name="broken_saga")
        .start(step_1, EmptyStore)
        .then(step_2)
        .then(step_3)
        .build()
    )

    engine = FlowEngine()
    with pytest.raises(CompensationError) as exc_info:
        await engine.run(flow, 1)

    err = exc_info.value
    assert "root business failure" in str(err.cause)
    assert "step_2" in err.compensation_errors
    # Even though step_2 rollback failed, step_1 rollback MUST still run!
    assert executed == ["comp_2_attempt", "comp_1"]
