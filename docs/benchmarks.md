# Benchmarks

All numbers below are reproducible locally with one command (`uv run python -m benchmarks.run_all`) from the `benchmarks/` suite inside the repository.

> **Environment:** macOS (`Darwin 27.2.0`, `arm64`) · Python `3.12.16` · Nemus `0.1.0` · FastAPI `0.165.0` · Django `6.1.4` · Django Ninja `1.8.0` · LangGraph `1.2.25` · OpenTelemetry SDK `1.45.3` · Prometheus Client `0.26.0`

## Methodology & Anti-Bias Guarantees

All four stacks implement the **exact same 3-process E-Commerce specification** (`order_checkout`, `order_refund`, `order_status`) with identical Pydantic domain models, parallel inventory + fraud execution, `RetryPolicy` (`tenacity` in baselines), timeouts, LIFO Saga rollback of warehouse inventory, SQLite persistence, OpenTelemetry spans, and Prometheus metrics.

---

## Summary of Results

| Metric | **Nemus** | Comparison |
|---|---|---|
| **Peak Cognitive Complexity** | **`6`** (max nesting: **`1`**) | **2.83× lower** than Pure FastAPI (`17`, nesting `4`), **1.83× lower** than Django (`11`) |
| **Maintainability Index (`radon`)** | **`50.58`** (Highest) | vs LangGraph `43.75`, Pure FastAPI `40.62`, Django `30.80` |
| **Saga Rollback Test Effort** | **`14 LOC`** | vs `32 LOC` (Pure FastAPI), `36 LOC` (Django), `38 LOC` (LangGraph) |
| **In-Process Engine Overhead (5-step `parallel`+`when`)** | **`0.254 ms` p50** (`+0.213 ms` vs raw Python) | **3.42× faster** than LangGraph (`0.871 ms`, `1,141 ops/s`) |
| **Real Uvicorn + On-Disk SQLite WAL (`200` reqs, `c=16`)** | **`1,061.1 RPS`** (`p50 9.66 ms`) | Retains **93.1%** of hand-written Pure FastAPI (`1,140.1 RPS`, `p50 11.58 ms`); **1.27× faster** than LangGraph (`837.2 RPS`) |
| **ASGI In-Memory HTTP (`160` reqs, `c=16`)** | **`2,947.6 RPS`** (`p50 3.60 ms`) | **1.21× faster** than Django Ninja (`2,441.1 RPS`), **2.26× faster** than LangGraph (`1,306.0 RPS`) |
| **AI-Agent Context Size (`tiktoken` `o200k_base`)** | **`865 tokens`** (Forest Mermaid) | **3.14× fewer (-68.2%)** than Pure FastAPI (`2,718`), **3.36× fewer** than LangGraph (`2,905`), **3.91× fewer** than Django (`3,382`) |
| **Soak Test (`1,000` Fault-Injected Runs)** | **`0` leaked tasks** | 100% Saga inventory invariant preserved (`39.1 KB` retained delta) |

---

## Pillar 1: Runtime Performance & Stability

### 1A. In-Process 5-Step Parallel + Branching Microbenchmark

| Engine | p50 (ms) | p95 (ms) | p99 (ms) | Ops / sec |
|---|---:|---:|---:|---:|
| Pure Python (`async def` + `asyncio.gather`) | 0.0413 | 0.0454 | 0.0565 | 23,864.2 |
| **Nemus (`capture_trace=False`)** | **0.2544** | **0.2757** | **0.3201** | **3,911.4** |
| **Nemus (`capture_trace=True`)** | **0.2575** | **0.2792** | **0.3062** | **3,857.1** |
| LangGraph (`StateGraph`) | 0.8706 | 0.9345 | 0.9825 | 1,140.5 |

### 1B. Real Uvicorn TCP HTTP (`127.0.0.1`) + On-Disk SQLite WAL (`200` reqs, `c=16`)

| Stack | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (RPS) |
|---|---:|---:|---:|---:|
| **Nemus (FastAPI)** | **9.663** | **42.298** | **47.175** | **1,061.1** |
| Pure FastAPI (manual service) | 11.577 | 31.383 | 42.029 | 1,140.1 |
| Django + Django Ninja (Uvicorn ASGI, sync `sqlite3`) | 9.188 | 30.500 | 49.353 | 1,194.0 |
| LangGraph + FastAPI | 14.891 | 40.302 | 55.791 | 837.2 |

!!! note "Honest Interpretation"
    Once real TCP HTTP and disk WAL database I/O enter the hot path, **Nemus retains 93.1% of raw hand-written FastAPI throughput** with a lower `p50` (`9.66 ms` vs `11.58 ms`) and better `p99` than both Django (`49.35 ms`) and LangGraph (`55.79 ms`). Synchronous Django scored slightly higher RPS on a local SQLite file because `sqlite3` executes directly under a thread lock without `aiosqlite` cross-thread queueing.

### 1C. Observability Tax Breakdown (E-Commerce Checkout Flow)

| Configuration | p50 (ms) | p95 (ms) | Delta vs Base (ms) |
|---|---:|---:|---:|
| Base (`capture_trace=False`) | 0.1541 | 0.2044 | `0.0000` |
| + `ExecutionTrace` | 0.1366 | 0.1781 | `~0.00` (noise) |
| + `PrometheusHooks` (cached label handles) | 0.1331 | 0.1561 | `~0.00` (noise) |
| + `OpenTelemetryHooks` (11 nested spans) | 0.2405 | 0.2886 | `+0.0864` |
| **All 3 Combined** | **0.2606** | **0.3182** | **`+0.1065`** |

### 1D. Fault-Injection Soak & Leak Test (`1,000` Iterations, 30% Fault Rate)

- **Committed orders:** `714` · **Saga rollbacks executed:** `286` · **Background `emit` drained:** `714`
- **Saga inventory invariant preserved (`stock + committed == initial`):** `True`
- **Leaked `asyncio` tasks after `aclose()`:** `0`
- **Peak traced memory:** `125.02 KB` (retained delta: `39.08 KB`)

---

## Pillar 2: Code Complexity & Maintainability

| Stack | SLOC | Avg CC | Max CC | Total Cognitive | Max Cognitive | Max Nesting | Maintainability Index | Saga Test LOC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Nemus (FastAPI)** | 579 | 2.24 | 8 | **13** | **6** | **1** | **50.58** | **14** |
| Pure FastAPI | 332 | 3.75 | 8 | 37 | 17 | 4 | 40.62 | 32 |
| Django + Django Ninja | 398 | 3.29 | 7 | 37 | 11 | 3 | 30.80 | 36 |
| LangGraph + FastAPI | 295 | 1.08 | 2 | 24 | 7 | 2 | 43.75 | 38 |

!!! note "Why Nemus Has More SLOC (`579` vs `332`)"
    Nemus trades upfront structure (explicit `Store` dataclasses, typed `Waypoint` units, and declarative `Flow.builder` wiring split across modules) for lower per-function complexity: peak cognitive complexity drops from `17` (nesting `4`) to `6` (nesting `1`), and Saga rollback tests shrink from `32–38 LOC` to `14 LOC`. For trivial single-step handlers, this extra structure is not worth the boilerplate — keep those as plain FastAPI endpoints.

---

## Pillar 3: Agentic Analyzability (`tiktoken` `o200k_base` + 20-Question Eval)

One of Nemus's strongest differentiators for AI-native engineering teams is **machine-readable Process Forest introspection**:

| Context Artifact | Tokens (`o200k_base`) | Ratio vs Nemus Mermaid |
|---|---:|---:|
| **Nemus Process Forest Mermaid (`/_nemus/forest/mermaid`)** | **865** | **1.00×** |
| Nemus Process Forest JSON (`/_nemus/forest`) | 2,451 | 2.83× |
| Pure FastAPI Full Source | 2,718 | **3.14×** |
| LangGraph Full Source | 2,905 | **3.36×** |
| Django + Django Ninja Full Source | 3,382 | **3.91×** |

### Programmatic Graph Introspection (No LLM Required for Topology Queries)

Because `FlowRegistry` exposes an immutable Process Forest IR at runtime, structural questions across 4 categories (*Topology & Concurrency*, *Reliability & Saga*, *Cross-Flow Impact Analysis*, and *Architectural Gap Detection*) can be answered directly by querying the graph rather than asking an LLM to grep source files. Our benchmark suite verifies that all **20 / 20** reference architecture questions are directly answerable from `FlowRegistry`'s IR (`bench_agentic.py`), and ships an optional `--live` runner to benchmark any LLM head-to-head across all four codebases.

---

## Honest Trade-offs & Positioning

- **Complementary to FastAPI / Django, not a replacement:** Trivial 1-step CRUD endpoints (`GET /users/{id}`) need less code and fewer abstractions as plain FastAPI routes. Use Nemus specifically where multi-step business logic starts accumulating nested `try/except`, retries, parallel I/O, and rollbacks — both styles live side by side in the same `Nemus(FastAPI)` app.
- **In-process vs durable execution (`Temporal`, `DBOS`, `Restate`):** Nemus is an **in-process** workflow engine with zero external infrastructure (no broker, no workflow state database). That keeps latency sub-millisecond (`~0.25 ms` engine overhead) for request-scoped backend flows, but means a running Saga will **not** resume automatically after a hard process crash (`SIGKILL`). For long-running or crash-recoverable workflows spanning minutes, hours, or days, use a durable orchestrator such as Temporal, DBOS, or Restate.
- **Deterministic backend flows vs LLM agent loops (`LangGraph`, `PydanticAI`):** Nemus targets deterministic backend business processes with strict typing and Saga compensations, rather than autonomous cyclic agent loops.

---

## Reproduce Locally

```bash
uv sync --all-extras --dev --group benchmarks
uv run python -m benchmarks.run_all
```

Optional live LLM evaluation against any OpenAI-compatible API:

```bash
BENCHMARK_LLM_API_KEY=... \
BENCHMARK_LLM_MODEL=gpt-4o-mini \
uv run python -m benchmarks.suites.bench_agentic --live
```
