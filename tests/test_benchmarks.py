"""Baseline smoke benchmark ensuring FlowEngine overhead stays lightweight."""

from __future__ import annotations

import time

import pytest

from nemus import (
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowEngine,
    waypoint,
)


@waypoint(name="step_1")
async def _s1(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
    return x + 1


@waypoint(name="step_2")
async def _s2(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
    return x * 2


@waypoint(name="step_3")
async def _s3(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
    return x - 3


@waypoint(name="step_4")
async def _s4(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
    return x + 5


@waypoint(name="step_5")
async def _s5(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
    return x


@pytest.mark.asyncio
async def test_five_node_flow_overhead_smoke_benchmark() -> None:
    flow = (
        Flow.builder(name="bench_flow")
        .start(_s1, EmptyStore)
        .then(_s2)
        .then(_s3)
        .then(_s4)
        .then(_s5)
        .build()
    )
    engine = FlowEngine(ExecutionOptions(capture_trace=False))

    iterations = 200
    started = time.perf_counter()
    for i in range(iterations):
        out = await engine.run(flow, i)
        assert out == ((i + 1) * 2) - 3 + 5
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    avg_ms = elapsed_ms / iterations
    # Generous CI-safe ceiling (< 2ms/run) while catching accidental O(N^2) regressions
    assert avg_ms < 2.0, f"5-node flow average overhead too high: {avg_ms:.3f} ms"
