"""Pillar 1: Runtime performance, HTTP load, observability tax, and soak tests.

Methodology safeguards:
- Explicit ``gc.collect()`` before each measurement round to avoid GC spill-over.
- Multi-round interleaved execution (3 rounds per benchmark) reporting the
  median across rounds plus min/max spread for full statistical transparency.
- Generous warmup before every round so CPython 3.12's adaptive specializing
  interpreter and SQLite page caches stabilize before timing begins.
"""

from __future__ import annotations

import asyncio
import gc
import os
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any, Literal, TypedDict

import httpx
from langgraph.graph import END, START, StateGraph
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from prometheus_client import CollectorRegistry

from benchmarks.baselines.django_app.app import create_django_asgi_app
from benchmarks.baselines.langgraph_app.app import create_langgraph_app
from benchmarks.baselines.pure_fastapi.app import create_pure_fastapi_app
from examples.ecommerce.app import create_ecommerce_app
from examples.ecommerce.flows import build_order_checkout_flow
from examples.ecommerce.models import CheckoutRequest, OrderItem
from examples.ecommerce.repository import (
    AuditLogCollector,
    FraudScoringService,
    InventoryService,
    NotificationCollector,
    SQLiteOrderRepository,
)
from nemus import (
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowEngine,
    FlowExecutionError,
    Way,
    Waypoint,
    waypoint,
)
from nemus.observability.metrics import PrometheusHooks
from nemus.observability.tracing import OpenTelemetryHooks


def _percentiles_ms(samples_sec: list[float]) -> dict[str, float]:
    ordered = sorted(samples_sec)
    n = len(ordered)
    if n == 0:
        return {"p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "mean_ms": 0.0}

    def _pct(p: float) -> float:
        idx = min(int(round((p / 100.0) * (n - 1))), n - 1)
        return ordered[idx] * 1000.0

    return {
        "p50_ms": round(_pct(50), 4),
        "p95_ms": round(_pct(95), 4),
        "p99_ms": round(_pct(99), 4),
        "mean_ms": round(statistics.fmean(ordered) * 1000.0, 4),
    }


def _aggregate_rounds(rounds_stats: list[dict[str, float]]) -> dict[str, float]:
    """Return median metrics across rounds plus min/max spread for key metrics."""
    agg: dict[str, float] = {
        "p50_ms": round(statistics.median(r["p50_ms"] for r in rounds_stats), 4),
        "p95_ms": round(statistics.median(r["p95_ms"] for r in rounds_stats), 4),
        "p99_ms": round(statistics.median(r["p99_ms"] for r in rounds_stats), 4),
        "mean_ms": round(statistics.median(r["mean_ms"] for r in rounds_stats), 4),
        "p50_min_ms": round(min(r["p50_ms"] for r in rounds_stats), 4),
        "p50_max_ms": round(max(r["p50_ms"] for r in rounds_stats), 4),
    }
    if "ops_per_sec" in rounds_stats[0]:
        agg["ops_per_sec"] = round(
            statistics.median(r["ops_per_sec"] for r in rounds_stats), 1
        )
    if "rps" in rounds_stats[0]:
        agg["rps"] = round(statistics.median(r["rps"] for r in rounds_stats), 1)
        agg["rps_min"] = round(min(r["rps"] for r in rounds_stats), 1)
        agg["rps_max"] = round(max(r["rps"] for r in rounds_stats), 1)
    return agg


class _MicroLGState(TypedDict, total=False):
    val: int
    left: int
    right: int
    out: str


async def bench_in_process_micro(
    iterations: int = 1000,
    rounds: int = 3,
    warmup: int = 100,
) -> dict[str, Any]:
    """Compare in-process execution overhead for an identical 5-step branching+parallel graph."""

    # 1. Pure Python async def + asyncio.gather
    async def pure_python_pipeline(x: int) -> str:
        n = x + 1
        left_val, right_val = await asyncio.gather(_add2(n), _mul3(n))
        combined = left_val + right_val
        return f"HIGH:{combined}" if combined > 50 else f"LOW:{combined}"

    async def _add2(v: int) -> int:
        return v + 2

    async def _mul3(v: int) -> int:
        return v * 3

    # 2. Nemus Flow
    @waypoint(name="step_inc")
    async def w_inc(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    @waypoint(name="step_add2")
    async def w_add2(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 2

    @waypoint(name="step_mul3")
    async def w_mul3(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x * 3

    @waypoint(name="step_high")
    async def w_high(pair: tuple[int, int], ctx: ExecutionContext[EmptyStore]) -> str:
        return f"HIGH:{pair[0] + pair[1]}"

    @waypoint(name="step_low")
    async def w_low(pair: tuple[int, int], ctx: ExecutionContext[EmptyStore]) -> str:
        return f"LOW:{pair[0] + pair[1]}"

    nemus_flow = (
        Flow.builder(name="micro_bench")
        .start(w_inc, EmptyStore)
        .parallel(w_add2, w_mul3, name="fork")
        .when(lambda p: p[0] + p[1] > 50, w_high, w_low, name="route")
        .build()
    )

    # 3. LangGraph StateGraph (requires a convergence node before conditional edges)
    async def lg_inc(state: _MicroLGState) -> dict[str, Any]:
        return {"val": state["val"] + 1}

    async def lg_add2(state: _MicroLGState) -> dict[str, Any]:
        return {"left": state["val"] + 2}

    async def lg_mul3(state: _MicroLGState) -> dict[str, Any]:
        return {"right": state["val"] * 3}

    async def lg_join(state: _MicroLGState) -> dict[str, Any]:
        return {}

    def lg_route(state: _MicroLGState) -> Literal["high", "low"]:
        return "high" if state["left"] + state["right"] > 50 else "low"

    async def lg_high(state: _MicroLGState) -> dict[str, Any]:
        return {"out": f"HIGH:{state['left'] + state['right']}"}

    async def lg_low(state: _MicroLGState) -> dict[str, Any]:
        return {"out": f"LOW:{state['left'] + state['right']}"}

    lg_builder: StateGraph[_MicroLGState] = StateGraph(_MicroLGState)
    lg_builder.add_node("inc", lg_inc)
    lg_builder.add_node("add2", lg_add2)
    lg_builder.add_node("mul3", lg_mul3)
    lg_builder.add_node("join", lg_join)
    lg_builder.add_node("high", lg_high)
    lg_builder.add_node("low", lg_low)
    lg_builder.add_edge(START, "inc")
    lg_builder.add_edge("inc", "add2")
    lg_builder.add_edge("inc", "mul3")
    lg_builder.add_edge("add2", "join")
    lg_builder.add_edge("mul3", "join")
    lg_builder.add_conditional_edges("join", lg_route, {"high": "high", "low": "low"})
    lg_builder.add_edge("high", END)
    lg_builder.add_edge("low", END)
    lg_graph = lg_builder.compile()

    engine_fast = FlowEngine(ExecutionOptions(capture_trace=False))
    engine_trace = FlowEngine(ExecutionOptions(capture_trace=True))

    runners: dict[str, Any] = {
        "pure_python_async": pure_python_pipeline,
        "nemus_no_trace": lambda i: engine_fast.run(nemus_flow, i),
        "nemus_with_trace": lambda i: engine_trace.run(nemus_flow, i),
        "langgraph_stategraph": lambda i: lg_graph.ainvoke({"val": i}),
    }

    # Global warmup across all engines before interleaved rounds
    for fn in runners.values():
        for i in range(warmup):
            await fn(i)

    round_results: dict[str, list[dict[str, float]]] = {k: [] for k in runners}
    for _r in range(rounds):
        for label, fn in runners.items():
            gc.collect()
            samples: list[float] = []
            total_start = time.perf_counter()
            for i in range(iterations):
                t0 = time.perf_counter()
                await fn(i)
                samples.append(time.perf_counter() - t0)
            total_elapsed = time.perf_counter() - total_start
            stats = _percentiles_ms(samples)
            stats["ops_per_sec"] = round(iterations / total_elapsed, 1)
            round_results[label].append(stats)

    pure_stats = _aggregate_rounds(round_results["pure_python_async"])
    nemus_fast_stats = _aggregate_rounds(round_results["nemus_no_trace"])
    nemus_trace_stats = _aggregate_rounds(round_results["nemus_with_trace"])
    lg_stats = _aggregate_rounds(round_results["langgraph_stategraph"])

    return {
        "iterations": iterations,
        "rounds": rounds,
        "warmup": warmup,
        "pure_python_async": pure_stats,
        "nemus_no_trace": nemus_fast_stats,
        "nemus_with_trace": nemus_trace_stats,
        "langgraph_stategraph": lg_stats,
        "nemus_vs_langgraph_speedup_x": round(
            lg_stats["p50_ms"] / max(nemus_fast_stats["p50_ms"], 1e-6), 2
        ),
        "nemus_overhead_over_pure_python_ms": round(
            nemus_fast_stats["p50_ms"] - pure_stats["p50_ms"], 4
        ),
    }


async def bench_observability_tax(
    iterations: int = 500,
    rounds: int = 3,
    warmup: int = 80,
) -> dict[str, Any]:
    """Measure incremental per-execution overhead of Trace, Prometheus, and OpenTelemetry."""
    flow = build_order_checkout_flow()
    repo = SQLiteOrderRepository(":memory:")
    await repo.initialize()
    inventory = InventoryService({"SKU-KEYBOARD": 200_000})
    resources = {
        "order_repo": repo,
        "inventory": inventory,
        "fraud_service": FraudScoringService(),
        "audit_log": AuditLogCollector(),
        "notifier": NotificationCollector(),
    }
    req = CheckoutRequest(
        customer_id="bench",
        customer_email="bench@example.com",
        items=[OrderItem(sku="SKU-KEYBOARD", quantity=1, unit_price=100.0)],
        express_shipping=False,
    )

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    otel_hooks = OpenTelemetryHooks(tracer=provider.get_tracer("bench.otel"))
    prom_hooks = PrometheusHooks(registry=CollectorRegistry())

    configs = {
        "base_no_trace": FlowEngine(
            ExecutionOptions(wait_for_side_effects=True, capture_trace=False)
        ),
        "with_trace": FlowEngine(
            ExecutionOptions(wait_for_side_effects=True, capture_trace=True)
        ),
        "with_prometheus": FlowEngine(
            ExecutionOptions(wait_for_side_effects=True, capture_trace=False),
            hooks=(prom_hooks,),
        ),
        "with_opentelemetry": FlowEngine(
            ExecutionOptions(wait_for_side_effects=True, capture_trace=False),
            hooks=(otel_hooks,),
        ),
        "all_combined": FlowEngine(
            ExecutionOptions(wait_for_side_effects=True, capture_trace=True),
            hooks=(prom_hooks, otel_hooks),
        ),
    }

    # Global warmup across all configurations before interleaved rounds
    for engine in configs.values():
        for _ in range(warmup):
            await engine.run(flow, req, resources=resources)
        exporter.clear()

    round_results: dict[str, list[dict[str, float]]] = {k: [] for k in configs}
    for _r in range(rounds):
        for label, engine in configs.items():
            gc.collect()
            exporter.clear()
            samples: list[float] = []
            for _ in range(iterations):
                t0 = time.perf_counter()
                await engine.run(flow, req, resources=resources)
                samples.append(time.perf_counter() - t0)
            exporter.clear()
            round_results[label].append(_percentiles_ms(samples))

    await repo.close()

    results: dict[str, Any] = {
        "iterations": iterations,
        "rounds": rounds,
        "warmup": warmup,
    }
    for label, r_list in round_results.items():
        results[label] = _aggregate_rounds(r_list)

    base_p50 = results["base_no_trace"]["p50_ms"]
    results["delta_ms_vs_base"] = {
        k: round(results[k]["p50_ms"] - base_p50, 4)
        for k in ("with_trace", "with_prometheus", "with_opentelemetry", "all_combined")
    }
    return results


async def bench_http_end_to_end(
    total_requests: int = 300,
    concurrency: int = 16,
    rounds: int = 3,
    warmup: int = 30,
) -> dict[str, Any]:
    """Benchmark full ASGI HTTP POST /api/v1/orders/checkout across all 4 stacks."""
    payload = {
        "customer_id": "bench-user",
        "customer_email": "bench@example.com",
        "items": [{"sku": "SKU-KEYBOARD", "quantity": 1, "unit_price": 99.0}],
        "express_shipping": True,
        "shipping_country": "PL",
    }

    async def _run_asgi_load(app: Any) -> dict[str, float]:
        transport = httpx.ASGITransport(app=app)
        round_stats: list[dict[str, float]] = []

        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            for _ in range(warmup):
                r = await client.post("/api/v1/orders/checkout", json=payload)
                assert r.status_code == 201, f"Warmup failed: {r.status_code} {r.text}"

            for _r in range(rounds):
                gc.collect()
                sem = asyncio.Semaphore(concurrency)
                samples: list[float] = []

                async def _one() -> None:
                    async with sem:
                        t0 = time.perf_counter()
                        r = await client.post("/api/v1/orders/checkout", json=payload)
                        assert r.status_code == 201
                        samples.append(time.perf_counter() - t0)

                started = time.perf_counter()
                await asyncio.gather(*(_one() for _ in range(total_requests)))
                elapsed = time.perf_counter() - started

                stats = _percentiles_ms(samples)
                stats["rps"] = round(total_requests / elapsed, 1)
                round_stats.append(stats)

        return _aggregate_rounds(round_stats)

    big_stock = {"SKU-KEYBOARD": 200_000}

    # 1. Nemus (FastAPI)
    nemus_app, nemus_c = create_ecommerce_app(
        db_path=":memory:", initial_stock=big_stock
    )
    await nemus_c.order_repo.initialize()
    nemus_stats = await _run_asgi_load(nemus_app)
    await nemus_app.flow_engine.aclose()
    await nemus_c.order_repo.close()

    # 2. Pure FastAPI
    pf_app, pf_c, _ = create_pure_fastapi_app(
        db_path=":memory:", initial_stock=big_stock
    )
    await pf_c.order_repo.initialize()
    pf_stats = await _run_asgi_load(pf_app)
    await pf_c.order_repo.close()

    # 3. Django + Django Ninja
    dj_app, dj_c, dj_svc = create_django_asgi_app(db_path=":memory:")
    dj_c.stock["SKU-KEYBOARD"] = 200_000
    dj_stats = await _run_asgi_load(dj_app)
    dj_svc.close()

    # 4. LangGraph + FastAPI
    lg_app, lg_c, _ = create_langgraph_app(
        db_path=":memory:", initial_stock=big_stock
    )
    await lg_c.order_repo.initialize()
    lg_stats = await _run_asgi_load(lg_app)
    await lg_c.order_repo.close()

    return {
        "total_requests": total_requests,
        "rounds": rounds,
        "concurrency": concurrency,
        "nemus_fastapi": nemus_stats,
        "pure_fastapi": pf_stats,
        "django_ninja": dj_stats,
        "langgraph_fastapi": lg_stats,
        "nemus_vs_pure_fastapi_p50_diff_ms": round(
            nemus_stats["p50_ms"] - pf_stats["p50_ms"], 4
        ),
        "nemus_vs_django_rps_ratio": round(
            nemus_stats["rps"] / max(dj_stats["rps"], 0.1), 2
        ),
        "nemus_vs_langgraph_rps_ratio": round(
            nemus_stats["rps"] / max(lg_stats["rps"], 0.1), 2
        ),
    }


async def bench_soak_memory_and_task_leaks(iterations: int = 1000) -> dict[str, Any]:
    """Run a 1,000-iteration fault-injection soak test checking memory and task leaks."""
    rng = random.Random(2026)
    initial_stock = 10_000
    state = {"stock": initial_stock, "committed": 0, "emitted": 0}

    class Reserve(Waypoint[int, int, EmptyStore]):
        async def handle(self, qty: int, context: ExecutionContext[EmptyStore]) -> int:
            state["stock"] -= qty
            return qty

        async def compensate(
            self, qty: int, out: int, context: ExecutionContext[EmptyStore]
        ) -> None:
            state["stock"] += out

    @waypoint(name="step_fail_30pct")
    async def maybe_fail(qty: int, ctx: ExecutionContext[EmptyStore]) -> int:
        if rng.random() < 0.30:
            raise RuntimeError("injected fault")
        state["committed"] += qty
        return qty

    async def bg_emit(_v: int, ctx: ExecutionContext[EmptyStore]) -> None:
        state["emitted"] += 1

    flow = (
        Flow.builder(name="soak_flow")
        .start(Reserve(), EmptyStore)
        .parallel(
            Way.from_waypoint(lambda q, c: q, name="branch_a"),
            Way.from_waypoint(lambda q, c: q, name="branch_b"),
        )
        .then(Way.from_waypoint(lambda pair, c: pair[0], name="join"))
        .then(maybe_fail)
        .emit(bg_emit, name="bg_audit")
        .build()
    )

    gc.collect()
    baseline_tasks = len(asyncio.all_tasks())
    tracemalloc.start()
    snap_before = tracemalloc.take_snapshot()

    async with FlowEngine(ExecutionOptions(wait_for_side_effects=False)) as engine:
        for _ in range(iterations):
            try:
                await engine.run(flow, 1)
            except FlowExecutionError:
                pass

    await asyncio.sleep(0)
    gc.collect()
    current_bytes, peak_bytes = tracemalloc.get_traced_memory()
    snap_after = tracemalloc.take_snapshot()
    tracemalloc.stop()

    leaked_tasks = len(asyncio.all_tasks()) - baseline_tasks
    diff_bytes = sum(stat.size_diff for stat in snap_after.compare_to(snap_before, "lineno"))

    return {
        "iterations": iterations,
        "committed_orders": state["committed"],
        "rolled_back_faults": iterations - state["committed"],
        "background_emits_completed": state["emitted"],
        "saga_invariant_preserved": (
            state["stock"] + state["committed"] == initial_stock
        ),
        "leaked_asyncio_tasks": leaked_tasks,
        "peak_traced_memory_kb": round(peak_bytes / 1024.0, 2),
        "retained_memory_delta_kb": round(max(diff_bytes, 0) / 1024.0, 2),
        "current_traced_memory_kb": round(current_bytes / 1024.0, 2),
    }


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def bench_real_uvicorn_and_disk_db(
    total_requests: int = 600,
    concurrency: int = 16,
    rounds: int = 3,
    warmup: int = 50,
) -> dict[str, Any]:
    """Benchmark all 4 stacks over real TCP HTTP (Uvicorn) + on-disk SQLite WAL DB."""
    payload = {
        "customer_id": "real-http-user",
        "customer_email": "real@example.com",
        "items": [{"sku": "SKU-KEYBOARD", "quantity": 1, "unit_price": 99.0}],
        "express_shipping": True,
        "shipping_country": "PL",
    }

    targets = {
        "nemus_fastapi": "benchmarks.uvicorn_apps:build_nemus_app",
        "pure_fastapi": "benchmarks.uvicorn_apps:build_pure_fastapi_app",
        "django_ninja": "benchmarks.uvicorn_apps:build_django_app",
        "langgraph_fastapi": "benchmarks.uvicorn_apps:build_langgraph_app",
    }

    results: dict[str, Any] = {
        "server": "uvicorn (real TCP 127.0.0.1)",
        "database": "SQLite on-disk (WAL mode, synchronous=NORMAL)",
        "total_requests_per_round": total_requests,
        "rounds": rounds,
        "total_requests": total_requests * rounds,
        "concurrency": concurrency,
    }

    with tempfile.TemporaryDirectory(prefix="nemus_bench_") as tmpdir:
        for stack_name, factory_ref in targets.items():
            port = _free_tcp_port()
            db_file = str(Path(tmpdir) / f"{stack_name}.db")
            env = {**os.environ, "BENCHMARK_DB_PATH": db_file}
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    factory_ref,
                    "--factory",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(port),
                    "--log-level",
                    "error",
                ],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            base_url = f"http://127.0.0.1:{port}"
            try:
                async with httpx.AsyncClient(
                    base_url=base_url,
                    timeout=15.0,
                    limits=httpx.Limits(
                        max_connections=concurrency * 2,
                        max_keepalive_connections=concurrency,
                    ),
                ) as client:
                    ready = False
                    for _ in range(80):
                        try:
                            probe = await client.post(
                                "/api/v1/orders/checkout", json=payload
                            )
                            if probe.status_code == 201:
                                ready = True
                                break
                        except httpx.ConnectError:
                            await asyncio.sleep(0.05)
                    if not ready:
                        stderr_out = (
                            proc.stderr.read().decode("utf-8", errors="ignore")
                            if proc.stderr
                            else ""
                        )
                        raise RuntimeError(
                            f"Uvicorn failed to start for {stack_name}: {stderr_out}"
                        )

                    # Warmup
                    for _ in range(warmup):
                        w = await client.post("/api/v1/orders/checkout", json=payload)
                        assert w.status_code == 201

                    round_stats: list[dict[str, float]] = []
                    for _r in range(rounds):
                        gc.collect()
                        sem = asyncio.Semaphore(concurrency)
                        samples: list[float] = []

                        async def _one() -> None:
                            async with sem:
                                t0 = time.perf_counter()
                                r = await client.post(
                                    "/api/v1/orders/checkout", json=payload
                                )
                                assert r.status_code == 201
                                samples.append(time.perf_counter() - t0)

                        started = time.perf_counter()
                        await asyncio.gather(*(_one() for _ in range(total_requests)))
                        elapsed = time.perf_counter() - started

                        stats = _percentiles_ms(samples)
                        stats["rps"] = round(total_requests / elapsed, 1)
                        round_stats.append(stats)

                results[stack_name] = _aggregate_rounds(round_stats)
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

    results["nemus_vs_pure_fastapi_p50_diff_ms"] = round(
        results["nemus_fastapi"]["p50_ms"] - results["pure_fastapi"]["p50_ms"], 4
    )
    results["nemus_vs_pure_fastapi_p95_diff_ms"] = round(
        results["nemus_fastapi"]["p95_ms"] - results["pure_fastapi"]["p95_ms"], 4
    )
    results["nemus_vs_django_rps_ratio"] = round(
        results["nemus_fastapi"]["rps"] / max(results["django_ninja"]["rps"], 0.1), 2
    )
    results["nemus_vs_langgraph_rps_ratio"] = round(
        results["nemus_fastapi"]["rps"] / max(results["langgraph_fastapi"]["rps"], 0.1),
        2,
    )
    return results


async def run_pillar_1() -> dict[str, Any]:
    """Execute all Pillar 1 runtime benchmarks and return structured metrics."""
    return {
        "in_process_micro": await bench_in_process_micro(),
        "http_end_to_end": await bench_http_end_to_end(),
        "real_uvicorn_disk_db": await bench_real_uvicorn_and_disk_db(),
        "observability_tax": await bench_observability_tax(),
        "soak_stability": await bench_soak_memory_and_task_leaks(),
    }
