"""Structured logging and contextvars correlation propagation tests."""

from __future__ import annotations

import asyncio
import logging

import pytest

from nemus import (
    EmptyStore,
    ExecutionContext,
    Flow,
    FlowEngine,
    FlowExecutionError,
    Way,
    waypoint,
)
from nemus.observability import (
    StructuredLoggingHooks,
    get_logging_context,
)


@pytest.mark.asyncio
async def test_structured_logging_contextvars_propagate_and_reset(
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[dict[str, str | None]] = []

    @waypoint(name="left_step")
    async def left_step(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        await asyncio.sleep(0.005)
        seen.append(get_logging_context())
        return x + 1

    @waypoint(name="right_step")
    def right_step(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        # Sync waypoint runs in AnyIO worker thread — contextvars must propagate!
        seen.append(get_logging_context())
        return x + 2

    flow = (
        Flow.builder(name="log_flow")
        .start(Way.parallel(left_step, right_step), EmptyStore)
        .build()
    )

    logger = logging.getLogger("nemus.test.logging")
    hooks = StructuredLoggingHooks(logger=logger, node_log_level=logging.INFO)
    engine = FlowEngine(hooks=(hooks,))

    with caplog.at_level(logging.INFO, logger="nemus.test.logging"):
        await engine.run(flow, 10)

    assert len(seen) == 2
    assert {entry["node_name"] for entry in seen} == {"left_step", "right_step"}
    assert all(entry["flow_name"] == "log_flow" for entry in seen)
    assert all(entry["execution_id"] is not None for entry in seen)

    # Context must be cleanly reset after flow completion
    assert get_logging_context() == {
        "execution_id": None,
        "flow_name": None,
        "node_name": None,
    }
    assert any("Flow 'log_flow' started" in r.message for r in caplog.records)
    assert any("Flow 'log_flow' completed" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_structured_logging_resets_context_on_error() -> None:
    @waypoint(name="fail_node")
    async def fail_node(_x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        assert get_logging_context()["node_name"] == "fail_node"
        raise RuntimeError("boom")

    flow = Flow.builder(name="err_log_flow").start(fail_node, EmptyStore).build()
    engine = FlowEngine(hooks=(StructuredLoggingHooks(),))
    with pytest.raises(FlowExecutionError):
        await engine.run(flow, 1)

    assert get_logging_context() == {
        "execution_id": None,
        "flow_name": None,
        "node_name": None,
    }


@pytest.mark.asyncio
async def test_structured_logging_logs_retry_compensation_and_side_effect_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from nemus import CompensationError, ExecutionOptions, RetryPolicy

    attempts = 0

    def broken_comp(_i: int, _o: int, _c: ExecutionContext[EmptyStore]) -> None:
        raise RuntimeError("comp fail")

    @waypoint(
        name="retry_step",
        retry=RetryPolicy(max_attempts=2, initial_delay_seconds=0.001, jitter=False),
        compensate=broken_comp,
    )
    async def retry_step(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient")
        return x

    @waypoint(name="ok_comp_step", compensate=lambda _i, _o, _c: None)
    async def ok_comp_step(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x

    @waypoint(name="explode")
    async def explode(_x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        raise ValueError("final boom")

    def bad_emit(_v: int, _c: ExecutionContext[EmptyStore]) -> None:
        raise RuntimeError("emit err")

    flow = (
        Flow.builder(name="log_all_events")
        .start(retry_step, EmptyStore)
        .then(ok_comp_step)
        .emit(bad_emit, name="bad_emit")
        .then(explode)
        .build()
    )

    logger = logging.getLogger("nemus.test.events")
    engine = FlowEngine(
        ExecutionOptions.wait_for_all(),
        hooks=(StructuredLoggingHooks(logger=logger),),
    )

    with (
        caplog.at_level(logging.INFO, logger="nemus.test.events"),
        pytest.raises(CompensationError),
    ):
        await engine.run(flow, 1)

    messages = "\n".join(r.message for r in caplog.records)
    assert "Retrying node 'retry_step'" in messages
    assert "Compensated node 'ok_comp_step'" in messages
    assert "Compensation failed for node 'retry_step'" in messages
    assert "Side effect 'bad_emit' raised an error" in messages
