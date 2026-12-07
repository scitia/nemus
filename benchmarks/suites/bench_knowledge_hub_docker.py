"""Stage 3: Real Uvicorn + Docker Qdrant Load & Concurrent Saga Consistency Benchmark.

Runs the Knowledge Hub FastAPI app (``NemusExtension``) in a separate Uvicorn
process talking to a real Docker Qdrant server over TCP (``QDRANT_URL``), with a
deterministic 10 ms simulated LLM latency stub (isolating Nemus + Qdrant I/O
from GPU token variance).

Measures:
1. Warmup (20 requests, excluded from metrics).
2. 3 independent load rounds (150 requests each, concurrency=16) reporting
   median + min/max across rounds for RPS, p50, p95, and p99.
3. Concurrent Saga Chaos Test (200 requests, concurrency=16, 25% injected
   post-Qdrant-upsert failures) verifying 0 orphaned vectors in real Docker Qdrant.
"""

from __future__ import annotations

import asyncio
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI
from qdrant_client import AsyncQdrantClient

from examples.knowledge_hub.app import create_knowledge_hub_app
from examples.knowledge_hub.clients import (
    KnowledgeHubServices,
    LLMCompletion,
    OfflineLLMClient,
    PublishCommitError,
    QdrantVectorStore,
)
from examples.knowledge_hub.models import PageVersion


class _FixedLatencyLLMClient(OfflineLLMClient):
    """Deterministic LLM stub with constant async I/O latency (no GPU noise)."""

    def __init__(self, *, latency_seconds: float = 0.01) -> None:
        super().__init__(fast_model="stub-10ms-7b", strong_model="stub-10ms-14b")
        self._latency_seconds = latency_seconds

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        temperature: float = 0.0,
    ) -> LLMCompletion:
        if self._latency_seconds > 0:
            await asyncio.sleep(self._latency_seconds)
        return await super().complete_json(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            model=model,
            temperature=temperature,
        )


class _FaultInjectingServices(KnowledgeHubServices):
    """Injects ``PublishCommitError`` for slugs prefixed with ``fail-``."""

    def mark_published(self, space: str, slug: str, version: int) -> PageVersion:
        if slug.startswith("fail-"):
            raise PublishCommitError(f"Injected post-Qdrant publish failure for {slug}")
        return super().mark_published(space, slug, version)


def build_uvicorn_bench_app() -> FastAPI:
    """ASGI app factory loaded inside the separate Uvicorn worker process."""
    qdrant_url = os.environ.get("QDRANT_URL", "http://localhost:6333")
    collection = os.environ.get("BENCH_QDRANT_COLLECTION", "knowledge_hub_stage3_bench")
    llm_delay_ms = float(os.environ.get("BENCH_LLM_DELAY_MS", "10.0"))
    services = _FaultInjectingServices(
        llm=_FixedLatencyLLMClient(latency_seconds=llm_delay_ms / 1000.0),
        vector_store=QdrantVectorStore(url=qdrant_url, collection_name=collection),
    )
    app, _nemus, _svc = create_knowledge_hub_app(services=services)
    return app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(round((pct / 100.0) * (len(sorted_vals) - 1))))
    return sorted_vals[idx]


async def _wait_for_server(base_url: str, timeout_s: float = 15.0) -> None:
    deadline = time.perf_counter() + timeout_s
    async with httpx.AsyncClient(timeout=2.0) as client:
        while time.perf_counter() < deadline:
            try:
                resp = await client.get(f"{base_url}/openapi.json")
                if resp.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.1)
    raise RuntimeError(f"Uvicorn server at {base_url} did not become ready in {timeout_s}s")


async def _reset_collection(qdrant_url: str, collection: str) -> None:
    client = AsyncQdrantClient(url=qdrant_url, check_compatibility=False)
    try:
        if await client.collection_exists(collection):
            await client.delete_collection(collection)
    finally:
        await client.close()


async def _count_qdrant_points(qdrant_url: str, collection: str) -> int:
    client = AsyncQdrantClient(url=qdrant_url, check_compatibility=False)
    try:
        if not await client.collection_exists(collection):
            return 0
        res = await client.count(collection_name=collection, exact=True)
        return int(res.count)
    finally:
        await client.close()


async def _run_batch(
    *,
    client: httpx.AsyncClient,
    base_url: str,
    slugs: list[str],
    concurrency: int,
) -> dict[str, Any]:
    sem = asyncio.Semaphore(concurrency)
    latencies_ms: list[float] = []
    status_counts: dict[int, int] = {}
    indexed_chunks_committed = 0

    async def _send_one(slug: str) -> None:
        nonlocal indexed_chunks_committed
        payload = {
            "space": "engineering",
            "slug": slug,
            "title": f"RFC {slug}: Structured Concurrency and Qdrant Saga",
            "body": (
                f"Document {slug} describes parallel RAG retrieval and LIFO Saga "
                "compensation handlers for Qdrant vector indexing."
            ),
            "author": "bench",
        }
        async with sem:
            t0 = time.perf_counter()
            resp = await client.post(f"{base_url}/api/v1/documents", json=payload)
            dt_ms = (time.perf_counter() - t0) * 1000.0
        latencies_ms.append(dt_ms)
        status_counts[resp.status_code] = status_counts.get(resp.status_code, 0) + 1
        if resp.status_code == 201:
            indexed_chunks_committed += int(resp.json()["indexed_chunks"])

    wall_start = time.perf_counter()
    await asyncio.gather(*(_send_one(slug) for slug in slugs))
    wall_s = time.perf_counter() - wall_start

    latencies_ms.sort()
    return {
        "requests": len(slugs),
        "concurrency": concurrency,
        "wall_seconds": round(wall_s, 4),
        "rps": round(len(slugs) / max(wall_s, 1e-6), 1),
        "p50_ms": round(_percentile(latencies_ms, 50), 3),
        "p95_ms": round(_percentile(latencies_ms, 95), 3),
        "p99_ms": round(_percentile(latencies_ms, 99), 3),
        "status_counts": status_counts,
        "indexed_chunks_committed": indexed_chunks_committed,
    }


async def run_stage_3_benchmark(
    *,
    qdrant_url: str = "http://localhost:6333",
    llm_delay_ms: float = 10.0,
    warmup_reqs: int = 20,
    rounds: int = 3,
    reqs_per_round: int = 150,
    chaos_reqs: int = 200,
    concurrency: int = 16,
) -> dict[str, Any]:
    """Execute the full Stage 3 real-Uvicorn + real-Docker-Qdrant benchmark."""
    project_root = Path(__file__).resolve().parents[2]
    load_collection = "knowledge_hub_stage3_load"
    chaos_collection = "knowledge_hub_stage3_chaos"

    # --- Part A: Warmup + 3-round Load Test ---
    await _reset_collection(qdrant_url, load_collection)
    port = _find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    env = {
        **os.environ,
        "QDRANT_URL": qdrant_url,
        "BENCH_QDRANT_COLLECTION": load_collection,
        "BENCH_LLM_DELAY_MS": str(llm_delay_ms),
    }
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "benchmarks.suites.bench_knowledge_hub_docker:build_uvicorn_bench_app",
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "error",
        ],
        cwd=str(project_root),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    round_results: list[dict[str, Any]] = []
    try:
        await _wait_for_server(base_url)
        limits = httpx.Limits(
            max_connections=concurrency * 2,
            max_keepalive_connections=concurrency * 2,
        )
        async with httpx.AsyncClient(timeout=30.0, limits=limits) as client:
            # Warmup (discarded)
            await _run_batch(
                client=client,
                base_url=base_url,
                slugs=[f"warmup-{i}" for i in range(warmup_reqs)],
                concurrency=min(8, concurrency),
            )
            # 3 measured rounds
            for r_idx in range(1, rounds + 1):
                res = await _run_batch(
                    client=client,
                    base_url=base_url,
                    slugs=[f"load-r{r_idx}-{i}" for i in range(reqs_per_round)],
                    concurrency=concurrency,
                )
                round_results.append(res)
        load_qdrant_points = await _count_qdrant_points(qdrant_url, load_collection)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()

    # --- Part B: Concurrent Saga Consistency Chaos Test (25% injected failures) ---
    await _reset_collection(qdrant_url, chaos_collection)
    port_chaos = _find_free_port()
    base_url_chaos = f"http://127.0.0.1:{port_chaos}"
    env_chaos = {
        **os.environ,
        "QDRANT_URL": qdrant_url,
        "BENCH_QDRANT_COLLECTION": chaos_collection,
        "BENCH_LLM_DELAY_MS": str(llm_delay_ms),
    }
    proc_chaos = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "benchmarks.suites.bench_knowledge_hub_docker:build_uvicorn_bench_app",
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(port_chaos),
            "--log-level",
            "error",
        ],
        cwd=str(project_root),
        env=env_chaos,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        await _wait_for_server(base_url_chaos)
        limits = httpx.Limits(
            max_connections=concurrency * 2,
            max_keepalive_connections=concurrency * 2,
        )
        chaos_slugs = [
            f"fail-{i}" if (i % 4 == 0) else f"ok-{i}" for i in range(chaos_reqs)
        ]
        async with httpx.AsyncClient(timeout=30.0, limits=limits) as client:
            chaos_res = await _run_batch(
                client=client,
                base_url=base_url_chaos,
                slugs=chaos_slugs,
                concurrency=concurrency,
            )
            # Spot-check that rolled-back drafts are NOT visible via CRUD GET
            rolled_back_check = await client.get(
                f"{base_url_chaos}/api/v1/spaces/engineering/documents/fail-0"
            )
            committed_check = await client.get(
                f"{base_url_chaos}/api/v1/spaces/engineering/documents/ok-1"
            )
        chaos_qdrant_points = await _count_qdrant_points(qdrant_url, chaos_collection)
    finally:
        proc_chaos.terminate()
        try:
            proc_chaos.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc_chaos.kill()

    expected_committed_chunks = chaos_res["indexed_chunks_committed"]
    orphaned_vectors = chaos_qdrant_points - expected_committed_chunks

    rps_vals = [r["rps"] for r in round_results]
    p50_vals = [r["p50_ms"] for r in round_results]
    p95_vals = [r["p95_ms"] for r in round_results]
    p99_vals = [r["p99_ms"] for r in round_results]

    summary = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "environment": {
            "os": f"{platform.system()} {platform.release()}",
            "machine": platform.machine(),
            "python": platform.python_version(),
            "qdrant_url": qdrant_url,
            "simulated_llm_delay_ms": llm_delay_ms,
            "uvicorn_workers": 1,
            "separate_load_generator_process": True,
        },
        "load_test": {
            "warmup_requests": warmup_reqs,
            "rounds": rounds,
            "requests_per_round": reqs_per_round,
            "concurrency": concurrency,
            "median_rps": round(statistics.median(rps_vals), 1),
            "rps_range": [min(rps_vals), max(rps_vals)],
            "median_p50_ms": round(statistics.median(p50_vals), 3),
            "median_p95_ms": round(statistics.median(p95_vals), 3),
            "median_p99_ms": round(statistics.median(p99_vals), 3),
            "qdrant_points_after_load": load_qdrant_points,
            "per_round": round_results,
        },
        "saga_chaos_test": {
            "total_requests": chaos_reqs,
            "concurrency": concurrency,
            "injected_fault_rate_pct": 25.0,
            "committed_201": chaos_res["status_counts"].get(201, 0),
            "failed_500_rolled_back": chaos_res["status_counts"].get(500, 0),
            "expected_qdrant_points": expected_committed_chunks,
            "actual_qdrant_points": chaos_qdrant_points,
            "orphaned_qdrant_vectors": orphaned_vectors,
            "saga_vector_invariant_preserved": (
                orphaned_vectors == 0
                and chaos_res["status_counts"].get(201, 0) == int(chaos_reqs * 0.75)
                and chaos_res["status_counts"].get(500, 0) == int(chaos_reqs * 0.25)
            ),
            "rolled_back_crud_get_status": rolled_back_check.status_code,
            "committed_crud_get_status": committed_check.status_code,
            "rps": chaos_res["rps"],
            "p50_ms": chaos_res["p50_ms"],
            "p95_ms": chaos_res["p95_ms"],
        },
    }

    results_dir = project_root / "benchmarks" / "results"
    results_dir.mkdir(parents=True, exist_ok=True)
    out_path = results_dir / "knowledge_hub_docker_summary.json"
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    result = asyncio.run(run_stage_3_benchmark())
    print(json.dumps(result, indent=2))
