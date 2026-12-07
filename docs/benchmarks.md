# Benchmarks

All numbers below are reproducible locally from the `benchmarks/` suite inside the repository (`uv run python -m benchmarks.run_all`, `bench_agentic --live`, and `bench_knowledge_hub_docker`).

> **Environment:** macOS (`Darwin 27.2.0`, Apple Silicon `arm64`, 32 GB) · Python `3.12.16` · Nemus `0.1.0` · FastAPI `0.165.0` · Django `6.1.4` · Django Ninja `1.8.0` · LangGraph `1.2.25` · OpenTelemetry SDK `1.45.3` · Prometheus Client `0.26.0` · Qdrant `1.13.4` (OrbStack Docker) · Ollama `qwen2.5:7b` + `nomic-embed-text`

## Methodology & Anti-Bias Guarantees

All four stacks implement the **exact same 3-process E-Commerce specification** (`order_checkout`, `order_refund`, `order_status`) with identical Pydantic domain models, parallel inventory + fraud execution, `RetryPolicy` (`tenacity` in baselines), timeouts, LIFO Saga rollback of warehouse inventory, SQLite persistence, OpenTelemetry spans, and Prometheus metrics.

---

## Summary of Results

| Metric | **Nemus** | Comparison |
|---|---|---|
| **Peak Cognitive Complexity** | **`6`** (max nesting: **`1`**) | **2.83× lower** than Pure FastAPI (`17`, nesting `4`), **1.83× lower** than Django (`11`) |
| **Maintainability Index (`radon`)** | **`50.58`** (Highest) | vs LangGraph `43.67`, Pure FastAPI `40.55`, Django `30.75` |
| **Saga Rollback Test Effort** | **`14 LOC`** | vs `32 LOC` (Pure FastAPI), `36 LOC` (Django), `38 LOC` (LangGraph) |
| **In-Process Engine Overhead (5-step `parallel`+`when`)** | **`0.251 ms` p50** (`+0.212 ms` vs raw Python) | **3.47× faster** than LangGraph (`0.871 ms`, `1,141 ops/s`) |
| **Real Uvicorn + On-Disk SQLite WAL (`200` reqs, `c=16`)** | **`1,126.1 RPS`** (`p50 10.94 ms`) | On par with hand-written Pure FastAPI (`1,057.6 RPS`, `p50 11.49 ms`); **1.28× faster** than LangGraph (`880.5 RPS`) |
| **ASGI In-Memory HTTP (`160` reqs, `c=16`)** | **`2,960.4 RPS`** (`p50 3.55 ms`) | **1.22× faster** than Django Ninja (`2,433.8 RPS`), **3.03× faster** than LangGraph (`978.0 RPS`) |
| **AI-Agent Context Size (`tiktoken` `o200k_base`)** | **`865 tokens`** (Forest Mermaid) | **3.15× fewer (-68.2%)** than Pure FastAPI (`2,724`), **3.37× fewer** than LangGraph (`2,911`), **3.92× fewer** than Django (`3,388`) |
| **Live 20-Q Eval (`qwen2.5:7b` on Ollama)** | **`85%`** (Forest JSON) · **`75%`** (Mermaid, **`14.2 s`**) | vs Pure FastAPI `80%` (`17.8 s`), LangGraph `75%` (`18.3 s`), Django `70%` (`19.6 s`) |
| **Concurrent Docker Qdrant Saga Chaos (`200` reqs, 25% faults)** | **`0` orphaned vectors** (`300 / 300` exact) | `150` committed, `50` rolled back cleanly in LIFO order across real TCP Qdrant |

---

## Pillar 1: Runtime Performance & Stability

### 1A. In-Process 5-Step Parallel + Branching Microbenchmark

| Engine | p50 (ms) | p95 (ms) | p99 (ms) | Ops / sec |
|---|---:|---:|---:|---:|
| Pure Python (`async def` + `asyncio.gather`) | 0.0386 | 0.0445 | 0.0557 | 25,758.8 |
| **Nemus (`capture_trace=False`)** | **0.2508** | **0.2696** | **0.3018** | **3,961.6** |
| **Nemus (`capture_trace=True`)** | **0.2563** | **0.2823** | **0.3034** | **3,869.7** |
| LangGraph (`StateGraph`) | 0.8707 | 0.9398 | 0.9905 | 1,140.9 |

### 1B. Real Uvicorn TCP HTTP (`127.0.0.1`) + On-Disk SQLite WAL (`200` reqs, `c=16`)

| Stack | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (RPS) |
|---|---:|---:|---:|---:|
| **Nemus (FastAPI)** | **10.941** | **32.937** | **43.517** | **1,126.1** |
| Pure FastAPI (manual service) | 11.495 | 35.209 | 59.089 | 1,057.6 |
| Django + Django Ninja (Uvicorn ASGI, sync `sqlite3`) | 10.124 | 26.006 | 33.295 | 1,208.5 |
| LangGraph + FastAPI | 13.525 | 41.529 | 58.487 | 880.5 |

!!! note "Honest Interpretation"
    Once real TCP HTTP and disk WAL database I/O enter the hot path, **Nemus performs on par with hand-written FastAPI** (within run-to-run SQLite WAL variance) while staying **1.28× faster** than LangGraph (`880.5 RPS`). Synchronous Django scores slightly higher RPS on a local SQLite file because `sqlite3` executes directly under a thread lock without `aiosqlite` cross-thread queueing.

### 1C. Observability Tax Breakdown (E-Commerce Checkout Flow)

| Configuration | p50 (ms) | p95 (ms) | Delta vs Base (ms) |
|---|---:|---:|---:|
| Base (`capture_trace=False`) | 0.1466 | 0.2001 | `0.0000` |
| + `ExecutionTrace` | 0.1347 | 0.1710 | `~0.00` (noise) |
| + `PrometheusHooks` (cached label handles) | 0.1309 | 0.1549 | `~0.00` (noise) |
| + `OpenTelemetryHooks` (11 nested spans) | 0.2450 | 0.3032 | `+0.0984` |
| **All 3 Combined** | **0.2645** | **0.3087** | **`+0.1179`** |

### 1D. Fault-Injection Soak & Leak Test (`1,000` Iterations, 30% Fault Rate)

- **Committed orders:** `714` · **Saga rollbacks executed:** `286` · **Background `emit` drained:** `714`
- **Saga inventory invariant preserved (`stock + committed == initial`):** `True`
- **Leaked `asyncio` tasks after `aclose()`:** `0`
- **Peak traced memory:** `132.9 KB` (retained delta: `32.77 KB`)

---

## Real-World Stability & Saga Consistency (Docker Qdrant — Knowledge Hub)

To validate Nemus on an AI/RAG workflow outside E-Commerce (`examples/knowledge_hub/`: 3-way `parallel`, optional `when` refinement, 2-level LIFO Saga across draft storage + **Qdrant** vector indexing, OpenTelemetry `gen_ai.*` spans), we ran two separate tests against real external services in OrbStack:

### Live End-to-End Latency Breakdown (Ollama `qwen2.5:7b` + `nomic-embed-text` + Docker Qdrant + Jaeger OTLP)

| Flow | Total Wall-Clock | LLM (`qwen2.5:7b`) | Qdrant + Embeddings | Nemus Engine + OTel + Other Steps |
|---|---:|---:|---:|---:|
| **`publish_document`** | `4,598.1 ms` | `4,458.5 ms` (`97.0%`) | `125.7 ms` index (`51.0 ms` RAG search hidden inside 3-way `parallel`) | `~13.7 ms` (**`< 0.3%`**; `parallel` `TaskGroup` overhead `0.27 ms`) |
| **`ask_knowledge_base`** | `1,781.0 ms` | `1,765.0 ms` (`99.1%`) | `14.5 ms` (`0.8%`) | `1.5 ms` (**`0.09%`**) |

### Separate-Process Load & Concurrent Saga Chaos Test (Real Uvicorn + Docker Qdrant, `10 ms` Deterministic LLM Stub)

Run via `bench_knowledge_hub_docker.py` (separate Uvicorn process + separate load-generator process + real Qdrant `1.13.4` TCP container, `20` warmup requests discarded, `3` measured rounds × `150` requests at `concurrency=16`, followed by a `200`-request concurrent Saga chaos run):

- **3-Round Load Test (`450` measured requests, `c=16`):**
  - **Median throughput:** **`407.0 RPS`** *(tight spread across rounds: `397.7 – 408.7 RPS`)*
  - **Median latency:** **`p50 36.46 ms`** · **`p95 51.94 ms`** · **`p99 54.69 ms`** *(including `10 ms` LLM stub + 2 live Qdrant TCP round-trips)*
  - **Vector integrity:** `470 / 470` requests (warmup + load) persisted exactly `940 / 940` vectors (`0` errors).
- **Concurrent Saga Chaos Test (`200` requests, `c=16`, `25%` post-Qdrant-upsert failures):**
  - `150` committed (`201 Created`) · `50` failed and rolled back (`500 Internal Server Error`)
  - Expected Qdrant vectors: **`300`** · Actual Qdrant vectors in Docker container: **`300`** (**`0` orphaned vectors**, `saga_vector_invariant_preserved = True`)
  - Throughput under 25% rollback rate: **`290.5 RPS`** (`p50 39.87 ms`)

*(Note: This suite validates Nemus stability and real-database Saga consistency rather than competing head-to-head on RPS against another framework.)*

---

## Pillar 2: Code Complexity & Maintainability

| Stack | SLOC | Avg CC | Max CC | Total Cognitive | Max Cognitive | Max Nesting | Maintainability Index | Saga Test LOC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Nemus (FastAPI)** | 579 | 2.24 | 8 | **13** | **6** | **1** | **50.58** | **14** |
| Pure FastAPI | 337 | 3.75 | 8 | 37 | 17 | 4 | 40.55 | 32 |
| Django + Django Ninja | 403 | 3.29 | 7 | 37 | 11 | 3 | 30.75 | 36 |
| LangGraph + FastAPI | 300 | 1.08 | 2 | 24 | 7 | 2 | 43.67 | 38 |

!!! note "Why Nemus Has More SLOC (`579` vs `337`)"
    Nemus trades upfront structure (explicit `Store` dataclasses, typed `Waypoint` units, and declarative `Flow.builder` wiring split across modules) for lower per-function complexity: peak cognitive complexity drops from `17` (nesting `4`) to `6` (nesting `1`), and Saga rollback tests shrink from `32–38 LOC` to `14 LOC`. For trivial single-step handlers, this extra structure is not worth the boilerplate — keep those as plain FastAPI endpoints.

---

## Pillar 3: Agentic Analyzability (`tiktoken` `o200k_base` + Live 20-Question Eval)

One of Nemus's strongest differentiators for AI-native engineering teams is **machine-readable Process Forest introspection**:

| Context Artifact | Tokens (`o200k_base`) | Ratio vs Nemus Mermaid |
|---|---:|---:|
| **Nemus Process Forest Mermaid (`/_nemus/forest/mermaid`)** | **865** | **1.00×** |
| Nemus Process Forest JSON (`/_nemus/forest`) | 2,451 | 2.83× |
| Pure FastAPI Full Source | 2,724 | **3.15×** |
| LangGraph Full Source | 2,911 | **3.37×** |
| Django + Django Ninja Full Source | 3,388 | **3.92×** |
| Nemus Full Source *(raw Python, without IR)* | 4,473 | 5.17× |

### Live 20-Question Architectural Eval (De-Biased, Local Ollama `qwen2.5:7b`)

All 20 questions use framework-neutral wording across 4 categories (*Topology*, *Reliability & Saga*, *Impact Analysis*, *Gap Detection*) with canonical alias matching across all four implementations (`benchmarks/results/agentic_live_results.json`):

| Context Given to `qwen2.5:7b` | Accuracy | Reliability & Saga | Latency | Prompt Tokens |
|---|---:|---:|---:|---:|
| **Nemus Process Forest JSON (`/_nemus/forest`)** | **85.0% (`17/20`)** | **100%** | `17.51 s` | `3,339` |
| Pure FastAPI Full Source | `80.0%` (`16/20`) | `80%` | `17.77 s` | `3,613` |
| **Nemus Process Forest Mermaid (`/_nemus/forest/mermaid`)** | **`75.0%` (`15/20`)** | **100%** | **`14.18 s`** | **`1,759`** |
| LangGraph Full Source | `75.0%` (`15/20`) | `80%` | `18.34 s` | `3,815` |
| Nemus Full Source *(raw Python)* | `75.0%` (`15/20`) | `100%` | `24.44 s` | `5,457` |
| Django + Django Ninja Source | `70.0%` (`14/20`) | `60%` | `19.55 s` | `4,278` |

!!! note "Honest Takeaway from the Live Eval"
    On a small 3-process codebase (~337 SLOC), a 7B model can still read a single FastAPI file fairly well (`80%`). Where Nemus pulls ahead cleanly is: (1) **highest accuracy (`85%`) and `100%` Reliability/Saga identification** via structured Forest JSON (whereas FastAPI, Django, and LangGraph all missed which exact step carried Saga compensation), (2) **2.1×–3.1× fewer prompt tokens and fastest inference (`14.18 s`)** via Forest Mermaid, and (3) **programmatic `FlowRegistry` queries without an LLM** — notably, *every* LLM run missed `Q12` (impact analysis of `load_order`), whereas querying `registry.shared_waypoints()["load_order"]` returns the exact answer deterministically (`20 / 20`).

---

## Honest Trade-offs & Positioning

- **Complementary to FastAPI / Django, not a replacement:** Trivial 1-step CRUD endpoints (`GET /users/{id}`) need less code and fewer abstractions as plain FastAPI routes. Use Nemus specifically where multi-step business logic starts accumulating nested `try/except`, retries, parallel I/O, and rollbacks — both styles live side by side in the same `Nemus(FastAPI)` or `NemusExtension` app.
- **In-process vs durable execution (`Temporal`, `DBOS`, `Restate`):** Nemus is an **in-process** workflow engine with zero external infrastructure (no broker, no workflow state database). That keeps latency sub-millisecond (`~0.25 ms` engine overhead) for request-scoped backend flows, but means a running Saga will **not** resume automatically after a hard process crash (`SIGKILL`). For long-running or crash-recoverable workflows spanning minutes, hours, or days, use a durable orchestrator such as Temporal, DBOS, or Restate.
- **Deterministic backend flows vs LLM agent loops (`LangGraph`, `PydanticAI`):** Nemus targets deterministic backend business processes (including deterministic AI/RAG pipelines with retries, timeouts, and Sagas) rather than autonomous cyclic agent loops.

---

## Reproduce Locally

```bash
uv sync --all-extras --dev --group benchmarks --group examples-ai
uv run python -m benchmarks.run_all
```

Live LLM evaluation against local Ollama (or any OpenAI-compatible API):

```bash
BENCHMARK_LLM_API_KEY=ollama \
BENCHMARK_LLM_BASE_URL=http://localhost:11434/v1 \
BENCHMARK_LLM_MODEL=qwen2.5:7b \
uv run python -m benchmarks.suites.bench_agentic --live
```

Real Docker Qdrant load & concurrent Saga consistency benchmark:

```bash
docker compose -f examples/knowledge_hub/docker-compose.yml up -d
uv run python -m benchmarks.suites.bench_knowledge_hub_docker
```
