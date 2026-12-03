"""Concurrency isolation, asyncio task leak, and Saga fault-injection chaos tests."""

from __future__ import annotations

import asyncio
import contextlib
import random
from dataclasses import dataclass

import pytest

from nemus import (
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowEngine,
    FlowExecutionError,
    Waypoint,
    waypoint,
)


@dataclass
class RequestStore:
    tag: str = ""
    steps_seen: int = 0


@pytest.mark.asyncio
async def test_100_concurrent_runs_have_zero_store_or_resource_leakage() -> None:
    @waypoint(name="write_store")
    async def write_store(req_id: str, ctx: ExecutionContext[RequestStore]) -> str:
        ctx.store.tag = req_id
        ctx.store.steps_seen += 1
        await asyncio.sleep(random.uniform(0.001, 0.01))
        return req_id

    @waypoint(name="verify_store")
    async def verify_store(req_id: str, ctx: ExecutionContext[RequestStore]) -> str:
        ctx.store.steps_seen += 1
        expected_resource = ctx.get_resource("req_token", str)
        assert ctx.store.tag == req_id
        assert ctx.store.steps_seen == 2
        assert expected_resource == f"tok-{req_id}"
        return f"{ctx.store.tag}:{expected_resource}"

    flow = (
        Flow.builder(name="concurrent_isolation")
        .start(write_store, RequestStore)
        .then(verify_store)
        .build()
    )
    engine = FlowEngine()

    async def run_one(idx: int) -> str:
        rid = f"req-{idx}"
        return await engine.run(flow, rid, resources={"req_token": f"tok-{rid}"})

    results = await asyncio.gather(*(run_one(i) for i in range(100)))
    assert results == [f"req-{i}:tok-req-{i}" for i in range(100)]


@pytest.mark.asyncio
async def test_no_leaked_asyncio_tasks_after_parallel_emit_timeout_and_saga() -> None:
    baseline = len(asyncio.all_tasks())
    bg_completed = 0

    async def bg_emit(_v: int, ctx: ExecutionContext[EmptyStore]) -> None:
        nonlocal bg_completed
        await asyncio.sleep(0.005)
        bg_completed += 1

    @waypoint(name="inc")
    def inc(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    @waypoint(name="p1")
    def p1(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x * 2

    @waypoint(name="p2")
    def p2(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x * 3

    @waypoint(name="sum")
    def sum_pair(pair: tuple[int, int], ctx: ExecutionContext[EmptyStore]) -> int:
        return pair[0] + pair[1]

    flow = (
        Flow.builder(name="task_leak_check")
        .start(inc, EmptyStore)
        .parallel(p1, p2)
        .then(sum_pair)
        .emit(bg_emit, name="bg_counter")
        .build()
    )

    async with FlowEngine(ExecutionOptions(wait_for_side_effects=False)) as engine:
        for i in range(25):
            await engine.run(flow, i)
    # After aclose(), every background task must be drained and cleaned up
    await asyncio.sleep(0)
    assert bg_completed == 25
    assert engine.pending_side_effects == 0
    assert len(asyncio.all_tasks()) == baseline


@pytest.mark.asyncio
async def test_saga_fault_injection_preserves_inventory_invariant() -> None:
    """Chaos test: random failures at multiple steps MUST never leak reserved stock."""
    rng = random.Random(42)
    initial_stock = 100
    state = {"stock": initial_stock, "committed_orders": 0}

    class ReserveStock(Waypoint[int, int, EmptyStore]):
        async def handle(self, qty: int, context: ExecutionContext[EmptyStore]) -> int:
            state["stock"] -= qty
            return qty

        async def compensate(
            self, qty: int, reserved: int, context: ExecutionContext[EmptyStore]
        ) -> None:
            state["stock"] += reserved

    @waypoint(name="charge_card")
    async def charge_card(qty: int, ctx: ExecutionContext[EmptyStore]) -> int:
        if rng.random() < 0.35:
            raise RuntimeError("payment declined")
        return qty

    @waypoint(name="commit_order")
    async def commit_order(qty: int, ctx: ExecutionContext[EmptyStore]) -> int:
        if rng.random() < 0.35:
            raise RuntimeError("db write failed")
        state["committed_orders"] += qty
        return qty

    flow = (
        Flow.builder(name="chaos_saga")
        .start(ReserveStock(), EmptyStore)
        .then(charge_card)
        .then(commit_order)
        .build()
    )
    engine = FlowEngine()

    for _ in range(60):
        with contextlib.suppress(FlowExecutionError):
            await engine.run(flow, 1)

    # Core Saga invariant: stock + committed_orders == initial_stock (zero leaks)
    assert state["committed_orders"] > 0
    assert state["stock"] + state["committed_orders"] == initial_stock
