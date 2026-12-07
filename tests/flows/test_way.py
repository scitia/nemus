"""Unit tests for Way combinators: then, when, parallel, emit, identity, sync/async."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

import pytest

from nemus import (
    BaseExecutionHooks,
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowEngine,
    FlowExecutionError,
    Way,
    WaypointContractType,
    emission_point,
    waypoint,
)


@dataclass
class SampleStore:
    notes: list[str] = field(default_factory=list)


@pytest.mark.asyncio
async def test_sequential_then_sync_and_async_waypoints() -> None:
    @waypoint(name="trim")
    def trim(text: str, ctx: ExecutionContext[SampleStore]) -> str:
        ctx.store.notes.append("trimmed")
        return text.strip()

    @waypoint(name="measure")
    async def measure(text: str, ctx: ExecutionContext[SampleStore]) -> int:
        await asyncio.sleep(0)
        ctx.store.notes.append("measured")
        return len(text)

    way = Way.from_waypoint(trim).then(measure)
    engine = FlowEngine()
    store = SampleStore()
    result = await engine.run(way, "  nemus  ", store=store)

    assert result == 5
    assert store.notes == ["trimmed", "measured"]


@pytest.mark.asyncio
async def test_identity_way() -> None:
    way: Way[str, str, EmptyStore] = Way.identity()
    engine = FlowEngine()
    assert await engine.run(way, "unchanged") == "unchanged"


@pytest.mark.asyncio
async def test_when_branch_sync_and_async_predicates() -> None:
    sync_way: Way[int, str, EmptyStore] = Way.when(
        lambda v: v > 0,
        lambda v, ctx: "POSITIVE",
        lambda v, ctx: "NON_POSITIVE",
        name="is_positive",
    )
    engine = FlowEngine()
    assert await engine.run(sync_way, 7) == "POSITIVE"
    assert await engine.run(sync_way, 0) == "NON_POSITIVE"

    async def async_pred(v: int, ctx: ExecutionContext[SampleStore]) -> bool:
        await asyncio.sleep(0)
        return v > 10 and "vip" in ctx.store.notes

    async_way: Way[int, str, SampleStore] = Way.when(
        async_pred,
        lambda v, ctx: "VIP_HIGH",
        lambda v, ctx: "REGULAR",
        name="vip_check",
    )
    vip_store = SampleStore(notes=["vip"])
    assert await engine.run(async_way, 20, store=vip_store) == "VIP_HIGH"
    assert await engine.run(async_way, 20, store=SampleStore()) == "REGULAR"


@pytest.mark.asyncio
async def test_when_predicate_error_is_wrapped() -> None:
    def bad_pred(_v: int) -> bool:
        raise RuntimeError("predicate exploded")

    way: Way[int, str, EmptyStore] = Way.when(
        bad_pred,
        lambda v, ctx: "a",
        lambda v, ctx: "b",
        name="broken_pred",
    )
    engine = FlowEngine()
    with pytest.raises(FlowExecutionError, match="broken_pred"):
        await engine.run(way, 1)


@pytest.mark.asyncio
async def test_parallel_executes_concurrently_and_preserves_order() -> None:
    async def slow_left(x: str, ctx: ExecutionContext[EmptyStore]) -> int:
        await asyncio.sleep(0.04)
        return len(x)

    async def slow_right(x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        await asyncio.sleep(0.04)
        return x.upper()

    way = Way.parallel(slow_left, slow_right, name="len_and_upper")
    engine = FlowEngine()
    started = time.perf_counter()
    left_res, right_res = await engine.run(way, "nemus")
    elapsed = time.perf_counter() - started

    assert (left_res, right_res) == (5, "NEMUS")
    # Concurrent execution should complete well below sequential 0.08s sum
    assert elapsed < 0.075


@pytest.mark.asyncio
async def test_parallel_cancels_sibling_on_branch_failure() -> None:
    sibling_cancelled = False

    async def failing_left(_x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        await asyncio.sleep(0.01)
        raise ValueError("left failed")

    async def slow_right(_x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        nonlocal sibling_cancelled
        try:
            await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            sibling_cancelled = True
            raise
        return "done"

    way = Way.parallel(failing_left, slow_right, name="cancel_test")
    engine = FlowEngine()
    with pytest.raises(FlowExecutionError, match="left failed"):
        await engine.run(way, "go")
    assert sibling_cancelled is True


@pytest.mark.asyncio
async def test_emit_inline_and_background_and_error_hook() -> None:
    events: list[str] = []
    captured_errors: list[tuple[str, BaseException]] = []

    class ErrorSpy(BaseExecutionHooks):
        def on_side_effect_error(
            self,
            node_id: str,
            node_name: str,
            error: BaseException,
            context: ExecutionContext[object],
        ) -> None:
            captured_errors.append((node_name, error))

    @emission_point(name="audit_ok", contract_type=WaypointContractType.CLOSED_OUTPUT)
    async def audit_ok(val: str, ctx: ExecutionContext[EmptyStore]) -> None:
        await asyncio.sleep(0.01)
        events.append(f"ok:{val}")

    @emission_point(name="audit_bad", contract_type=WaypointContractType.OPEN_OUTPUT)
    async def audit_bad(val: str, ctx: ExecutionContext[EmptyStore]) -> None:
        raise RuntimeError(f"webhook down for {val}")

    @waypoint(name="finish")
    def finish(s: str, ctx: ExecutionContext[EmptyStore]) -> str:
        return f"{s}-done"

    way = Way.from_waypoint(finish).emit(audit_ok).emit(audit_bad)

    # Mode 1: wait_for_side_effects=True
    engine_sync = FlowEngine(ExecutionOptions.wait_for_all(), hooks=(ErrorSpy(),))
    res = await engine_sync.run_with_result(way, "job1")
    assert res.output == "job1-done"
    assert events == ["ok:job1-done"]
    assert len(captured_errors) == 1
    assert captured_errors[0][0] == "audit_bad"
    assert len(res.trace.side_effect_errors()) == 1

    # Mode 2: wait_for_side_effects=False -> drained on aclose()
    events.clear()
    captured_errors.clear()
    engine_bg = FlowEngine(ExecutionOptions.defaults(), hooks=(ErrorSpy(),))
    out = await engine_bg.run(way, "job2")
    assert out == "job2-done"
    await engine_bg.aclose()
    assert events == ["ok:job2-done"]
    assert len(captured_errors) == 1


@pytest.mark.asyncio
async def test_sync_blocking_waypoint_does_not_block_event_loop() -> None:
    heartbeat_ticks = 0

    def blocking_step(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        time.sleep(0.03)
        return x + 1

    async def ticker() -> None:
        nonlocal heartbeat_ticks
        for _ in range(3):
            await asyncio.sleep(0.008)
            heartbeat_ticks += 1

    engine = FlowEngine()
    way = Way.from_waypoint(blocking_step, name="blocking")
    res, _ = await asyncio.gather(engine.run(way, 41), ticker())
    assert res == 42
    assert heartbeat_ticks >= 2


@pytest.mark.asyncio
async def test_multi_way_parallel_three_and_four_branches_and_cancellation() -> None:
    @waypoint(name="b1")
    async def b1(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        await asyncio.sleep(0.01)
        return x + 1

    @waypoint(name="b2")
    async def b2(x: int, ctx: ExecutionContext[EmptyStore]) -> str:
        await asyncio.sleep(0.01)
        return f"v={x}"

    @waypoint(name="b3")
    async def b3(x: int, ctx: ExecutionContext[EmptyStore]) -> bool:
        return x > 0

    @waypoint(name="b4")
    async def b4(x: int, ctx: ExecutionContext[EmptyStore]) -> float:
        return float(x) * 2.5

    engine = FlowEngine()
    three_way = Way.parallel(b1, b2, b3, name="three_checks")
    assert await engine.run(three_way, 4) == (5, "v=4", True)

    four_way = Way.parallel(b1, b2, b3, b4, name="four_checks")
    assert await engine.run(four_way, 4) == (5, "v=4", True, 10.0)

    # Failure in 3rd branch cancels siblings 1 and 2
    cancelled: list[str] = []

    async def slow_one(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        try:
            await asyncio.sleep(5.0)
            return x
        except asyncio.CancelledError:
            cancelled.append("one")
            raise

    async def slow_two(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        try:
            await asyncio.sleep(5.0)
            return x
        except asyncio.CancelledError:
            cancelled.append("two")
            raise

    async def failing_three(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        await asyncio.sleep(0.01)
        raise RuntimeError("third failed")

    cancel_three = Way.parallel(slow_one, slow_two, failing_three, name="cancel_3")
    with pytest.raises(FlowExecutionError, match="third failed"):
        await engine.run(cancel_three, 1)
    assert set(cancelled) == {"one", "two"}


@pytest.mark.asyncio
async def test_optional_when_without_negative_passes_through_unchanged() -> None:
    @waypoint(name="double")
    def double(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x * 2

    engine = FlowEngine()
    opt_way = Way.when(lambda x: x > 10, double, name="maybe_double")
    assert await engine.run(opt_way, 5) == 5
    assert await engine.run(opt_way, 20) == 40


@pytest.mark.asyncio
async def test_async_function_waypoint_and_compensation_run_on_event_loop_thread() -> (
    None
):
    """Regression: @waypoint async def must NOT bounce through anyio.to_thread."""
    import threading

    loop_thread_id = threading.get_ident()
    observed_threads: list[int] = []

    async def async_comp(
        _inp: int, _out: int, _ctx: ExecutionContext[EmptyStore]
    ) -> None:
        observed_threads.append(threading.get_ident())

    @waypoint(name="async_wp", compensate=async_comp)
    async def async_wp(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        observed_threads.append(threading.get_ident())
        return x + 1

    @waypoint(name="fail_after")
    async def fail_after(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        raise RuntimeError("trigger compensation")

    flow = (
        Flow.builder(name="thread_check")
        .start(async_wp, EmptyStore)
        .then(fail_after)
        .build()
    )
    engine = FlowEngine()
    with pytest.raises(FlowExecutionError, match="trigger compensation"):
        await engine.run(flow, 1)

    assert observed_threads == [loop_thread_id, loop_thread_id]
