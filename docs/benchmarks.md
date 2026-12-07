# Benchmarks

All measurements compare **Nemus** against **Pure FastAPI**, **Django + Django Ninja**, and **LangGraph** on the exact same 3-process E-Commerce specification (parallel checks, conditional routing, retries, timeouts, LIFO Saga rollback, SQLite WAL, OpenTelemetry, Prometheus) and are reproducible from `benchmarks/`.

<div class="nemus-metrics">
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">0.048 ms</div>
    <div class="nemus-metric-card__label">In-Process Engine Latency</div>
    <div class="nemus-metric-card__detail"><code>+9 µs</code> over raw Python; <code>18.2×</code> faster than LangGraph (<code>0.869 ms</code>).</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">94%</div>
    <div class="nemus-metric-card__label">Raw FastAPI HTTP Parity</div>
    <div class="nemus-metric-card__detail"><code>962.7 RPS</code> vs <code>1,023.8 RPS</code> over real Uvicorn + SQLite WAL (<code>1,800</code> reqs).</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">13 vs 23</div>
    <div class="nemus-metric-card__label">Total Cognitive Complexity</div>
    <div class="nemus-metric-card__detail">Peak <code>6</code> (nesting <code>1</code>) vs <code>10</code> in FastAPI and <code>13</code> in LangGraph (SonarSource spec).</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">68% less</div>
    <div class="nemus-metric-card__label">AI-Agent Context</div>
    <div class="nemus-metric-card__detail"><code>865</code> tokens (Forest Mermaid) vs <code>2,724</code> in FastAPI; <code>20/20</code> deterministic IR queries.</div>
  </div>
</div>

??? info "Environment & Methodology Safeguards"
    - **Host:** macOS (`Darwin 27.2.0`, Apple Silicon `arm64`, 32 GB) · Python `3.12.16` · Nemus `0.1.0` · FastAPI `0.165.0` · Django `6.1.4` · Django Ninja `1.8.0` · LangGraph `1.2.25` · OpenTelemetry SDK `1.45.3` · Prometheus Client `0.26.0` · Qdrant `1.13.4` (OrbStack Docker) · Ollama `qwen2.5:7b` + `nomic-embed-text`.
    - **Multi-round interleaved runs:** Every runtime benchmark warms up CPython and SQLite caches first, runs `gc.collect()` before each round, executes **3 independent rounds**, and reports the **median** plus **min–max spread**.
    - **SonarSource Cognitive Complexity:** Context managers (`with` / `async with`) and `try` bodies do **not** increment nesting; nested closures increment nesting inside their enclosing function without double-counting.
    - **Baseline fairness:** The LangGraph baseline omits OpenTelemetry/Prometheus hooks, making its runtime comparison slightly lighter than Nemus and Pure FastAPI.

---

## 1. Runtime Speed & HTTP Throughput

=== "In-Process Engine (Higher is Better)"

    5-step workflow with parallel fan-out/fan-in and conditional routing (`3` interleaved rounds × `1,000` iterations, median reported):

    <div class="nemus-chart">
      <div class="nemus-chart__caption">Throughput — Operations / sec (higher is better)</div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">Pure Python (<code>asyncio.gather</code>)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 100%"></div></div>
        <div class="nemus-bar-row__value">25,673 ops/s · 0.039 ms</div>
      </div>
      <div class="nemus-bar-row nemus-bar-row--highlight">
        <div class="nemus-bar-row__label">Nemus (<code>capture_trace=False</code>)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 80.4%"></div></div>
        <div class="nemus-bar-row__value">20,653 ops/s · 0.048 ms</div>
      </div>
      <div class="nemus-bar-row nemus-bar-row--highlight">
        <div class="nemus-bar-row__label">Nemus (<code>capture_trace=True</code>)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 76.9%"></div></div>
        <div class="nemus-bar-row__value">19,750 ops/s · 0.049 ms</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">LangGraph (<code>StateGraph</code>)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 4.4%"></div></div>
        <div class="nemus-bar-row__value">1,140 ops/s · 0.869 ms</div>
      </div>
    </div>

    Nemus adds **`+9 µs`** (`0.009 ms`) of orchestration overhead over raw `asyncio.gather` and runs **18.2× faster** than LangGraph (`StateGraph` includes its idiomatic convergence node before conditional edges).

=== "Real Uvicorn + SQLite WAL (Higher is Better)"

    Full HTTP `POST /api/v1/orders/checkout` over live TCP (`127.0.0.1`) with on-disk SQLite WAL (`3` rounds × `600` requests = `1,800` requests per stack, `concurrency=16`):

    <div class="nemus-chart">
      <div class="nemus-chart__caption">Median HTTP Throughput — Requests / sec (higher is better)</div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">Pure FastAPI (manual service)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 100%"></div></div>
        <div class="nemus-bar-row__value">1,023.8 RPS · p50 11.3 ms</div>
      </div>
      <div class="nemus-bar-row nemus-bar-row--highlight">
        <div class="nemus-bar-row__label">Nemus (FastAPI)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 94.0%"></div></div>
        <div class="nemus-bar-row__value">962.7 RPS · p50 12.7 ms</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">Django + Django Ninja</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 87.5%"></div></div>
        <div class="nemus-bar-row__value">895.7 RPS · p50 13.6 ms</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">LangGraph + FastAPI</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 87.4%"></div></div>
        <div class="nemus-bar-row__value">894.7 RPS · p50 12.7 ms</div>
      </div>
    </div>

    Because Nemus runs on top of FastAPI, raw hand-written FastAPI stays #1. Once real TCP and SQLite WAL I/O dominate, **Nemus retains ~94% of raw FastAPI throughput** (with overlapping round spreads and the lowest `p99`: `42.8 ms` vs `48.0–62.8 ms`).

=== "Observability Tax (Lower is Better)"

    Incremental per-execution cost of adding tracing and metrics to the full E-Commerce checkout flow (`3` interleaved rounds × `500` iterations):

    <div class="nemus-chart">
      <div class="nemus-chart__caption">Median Latency — Milliseconds per execution (lower is better)</div>
      <div class="nemus-bar-row nemus-bar-row--highlight">
        <div class="nemus-bar-row__label">Base (<code>capture_trace=False</code>)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 45.9%"></div></div>
        <div class="nemus-bar-row__value">0.120 ms (base)</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">+ <code>ExecutionTrace</code></div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 48.7%"></div></div>
        <div class="nemus-bar-row__value">0.128 ms (+7.4 µs)</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">+ <code>PrometheusHooks</code></div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 49.3%"></div></div>
        <div class="nemus-bar-row__value">0.129 ms (+8.8 µs)</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">+ <code>OpenTelemetryHooks</code> (11 spans)</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 91.3%"></div></div>
        <div class="nemus-bar-row__value">0.240 ms (+0.119 ms)</div>
      </div>
      <div class="nemus-bar-row">
        <div class="nemus-bar-row__label">All 3 Combined</div>
        <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 100%"></div></div>
        <div class="nemus-bar-row__value">0.262 ms (+0.142 ms)</div>
      </div>
    </div>

??? abstract "Raw runtime tables (p50 / p95 / p99, min–max spreads & ASGI in-memory)"
    **In-Process 5-Step Parallel + Branching (`3 × 1,000` iters)**

    | Engine | Median p50 (ms) | p50 Spread | p95 (ms) | p99 (ms) | Ops / sec |
    |---|---:|---:|---:|---:|---:|
    | Pure Python (`asyncio.gather`) | 0.0387 | 0.0386–0.0387 | 0.0451 | 0.0518 | 25,673.1 |
    | **Nemus (`capture_trace=False`)** | **0.0477** | 0.0454–0.0492 | **0.0537** | **0.0675** | **20,652.8** |
    | **Nemus (`capture_trace=True`)** | **0.0494** | 0.0494–0.0494 | **0.0570** | **0.0712** | **19,749.7** |
    | LangGraph (`StateGraph`) | 0.8693 | 0.8680–0.8705 | 0.9412 | 0.9964 | 1,139.8 |

    **Real Uvicorn TCP + On-Disk SQLite WAL (`3 × 600` reqs, `c=16`)**

    | Stack | p50 (ms) | p95 (ms) | p99 (ms) | Median RPS (min–max) |
    |---|---:|---:|---:|---:|
    | Pure FastAPI | 11.287 | 37.804 | 48.009 | 1,023.8 (`998.4–1,068.0`) |
    | **Nemus (FastAPI)** | **12.664** | **34.839** | **42.766** | **962.7** (`892.0–1,025.2`) |
    | Django + Django Ninja | 13.575 | 40.759 | 48.173 | 895.7 (`871.1–975.2`) |
    | LangGraph + FastAPI | 12.658 | 40.979 | 62.774 | 894.7 (`890.6–931.9`) |

    **ASGI In-Memory HTTP (`3 × 300` reqs, `c=16`)**

    | Stack | p50 (ms) | p95 (ms) | p99 (ms) | Median RPS (min–max) |
    |---|---:|---:|---:|---:|
    | Pure FastAPI | 2.519 | 2.882 | 2.981 | 5,788.1 (`5,724.6–5,989.8`) |
    | **Nemus (FastAPI)** | **3.404** | **3.888** | **4.007** | **4,243.4** (`4,089.5–4,301.4`) |
    | Django + Django Ninja | 6.126 | 7.202 | 7.675 | 2,457.1 (`2,456.2–2,485.8`) |
    | LangGraph + FastAPI | 12.050 | 24.751 | 27.805 | 1,213.2 (`1,211.8–1,282.0`) |

---

## 2. Code Complexity & Maintainability

Decomposing orchestration into small typed waypoints flattens nesting and reduces cognitive load across all three E-Commerce processes (measured with `radon` and SonarSource Cognitive Complexity):

<div class="nemus-chart">
  <div class="nemus-chart__caption">Total Cognitive Complexity across orchestration code (lower is better)</div>
  <div class="nemus-bar-row nemus-bar-row--highlight">
    <div class="nemus-bar-row__label">Nemus (FastAPI)</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 43.3%"></div></div>
    <div class="nemus-bar-row__value">13 total · peak 6 · nesting 1</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">LangGraph + FastAPI</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 73.3%"></div></div>
    <div class="nemus-bar-row__value">22 total · peak 13 · nesting 3</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">Pure FastAPI</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 76.7%"></div></div>
    <div class="nemus-bar-row__value">23 total · peak 10 · nesting 3</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">Django + Django Ninja</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 100%"></div></div>
    <div class="nemus-bar-row__value">30 total · peak 7 · nesting 2</div>
  </div>
</div>

!!! note "Honest SLOC Trade-off"
    Nemus has more total lines (`579` SLOC across 4 modules vs `337` in single-file Pure FastAPI) because it makes `Store` dataclasses, typed waypoints, and flow graphs explicit. In exchange, it achieves the **highest Maintainability Index (`50.58` vs `30.75–43.67`)**, **flattest nesting (`1` vs `2–3`)**, and **zero-mock node overrides** in tests without initializing a database. Keep trivial 1-step CRUD endpoints as plain FastAPI routes.

??? abstract "Full complexity & runnable Saga test metrics (`benchmarks/baselines/saga_tests.py`)"
    | Stack | SLOC | Avg CC | Total Cognitive | Max Cognitive | Max Nesting | Maintainability Index | Saga Test SLOC* |
    |---|---:|---:|---:|---:|---:|---:|---:|
    | **Nemus (FastAPI)** | 579 | 2.24 | **13** | **6** | **1** | **50.58** | 23 *(zero DB / zero mock)* |
    | Pure FastAPI | 337 | 3.75 | 23 | 10 | 3 | 40.55 | 14 *(DB init + patch)* |
    | Django + Django Ninja | 403 | 3.29 | 30 | 7 | 2 | 30.75 | 12 *(ASGI init + patch)* |
    | LangGraph + FastAPI | 300 | 1.08 | 22 | 13 | 3 | 43.67 | 14 *(DB init + patch)* |

    *\*For a repository-boundary failure (`order_repo.save`), all four stacks take ~12–23 SLOC; Nemus's testing edge is architectural isolation — `FlowTestHarness.override("node", stub)` injects faults into **any** named node without DB initialization or `unittest.mock.patch`, with built-in `run.assert_compensated(...)` trace verification.*

---

## 3. AI-Agent Context Compression

Because every `FlowRegistry` exports a live Process Forest graph directly from code (`/_nemus/forest/mermaid` and `/_nemus/forest`), AI coding agents can inspect full topology, policies, and shared steps in a fraction of the tokens:

<div class="nemus-chart">
  <div class="nemus-chart__caption">Tokens to Understand the 3-Process Service — tiktoken o200k_base (lower is better)</div>
  <div class="nemus-bar-row nemus-bar-row--highlight">
    <div class="nemus-bar-row__label">Nemus Forest Mermaid (<code>/_nemus/forest/mermaid</code>)</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 25.5%"></div></div>
    <div class="nemus-bar-row__value">865 tok (3.15× smaller)</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">Nemus Forest JSON (<code>/_nemus/forest</code>)</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 72.3%"></div></div>
    <div class="nemus-bar-row__value">2,451 tok</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">Pure FastAPI Full Source</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 80.4%"></div></div>
    <div class="nemus-bar-row__value">2,724 tok</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">LangGraph Full Source</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 85.9%"></div></div>
    <div class="nemus-bar-row__value">2,911 tok</div>
  </div>
  <div class="nemus-bar-row">
    <div class="nemus-bar-row__label">Django + Django Ninja Full Source</div>
    <div class="nemus-bar-row__track"><div class="nemus-bar-row__fill" style="width: 100%"></div></div>
    <div class="nemus-bar-row__value">3,388 tok</div>
  </div>
</div>

Better still: architectural and impact-analysis queries (such as *"which flows break if `load_order` changes?"*) can be answered **programmatically via `FlowRegistry`** (`20 / 20` deterministic accuracy, `0` LLM tokens, `0%` hallucination).

??? abstract "Live 20-question eval on local Ollama (`qwen2.5:7b`)"
    | Context Given to `qwen2.5:7b` | Accuracy | Reliability & Saga | Latency | Prompt Tokens |
    |---|---:|---:|---:|---:|
    | **Nemus Forest JSON** | **85.0% (`17/20`)** | **100%** | `17.51 s` | `3,339` |
    | Pure FastAPI Full Source | `80.0%` (`16/20`) | `80%` | `17.77 s` | `3,613` |
    | **Nemus Forest Mermaid** | **`75.0%` (`15/20`)** | **100%** | **`14.18 s`** | **`1,759`** |
    | LangGraph Full Source | `75.0%` (`15/20`) | `80%` | `18.34 s` | `3,815` |
    | Nemus Full Source *(raw Python)* | `75.0%` (`15/20`) | `100%` | `24.44 s` | `5,457` |
    | Django + Django Ninja Source | `70.0%` (`14/20`) | `60%` | `19.55 s` | `4,278` |

    *Caveat: `N=20` questions on one local 7B model (~337 SLOC app), so a 1-question gap (`17/20` vs `16/20`) is not a statistical proof. The reliable takeaways are `3.15×–3.92×` context compression, `100%` Reliability/Saga identification on both IR views, and `20/20` deterministic `FlowRegistry` queries.*

---

## 4. Honest Positioning & Reproduce Locally

- **Complementary to FastAPI:** Keep trivial 1-step CRUD handlers as plain FastAPI routes — both coexist in the same `Nemus(FastAPI)` or `NemusExtension` app.
- **In-process vs durable execution:** Nemus runs in-process (`~0.048 ms` engine execution, zero external broker). For multi-hour or `SIGKILL`-recoverable workflows, use [Temporal](https://temporal.io/), [DBOS](https://www.dbos.dev/), or [Restate](https://restate.dev/).
- **Deterministic flows vs cyclic agent loops:** Nemus targets deterministic backend and AI/RAG pipelines rather than autonomous cyclic agent loops ([LangGraph](https://www.langchain.com/langgraph), [PydanticAI](https://ai.pydantic.dev/)).

```bash
# Reproduce all benchmarks + runnable Saga rollback tests
uv sync --all-extras --dev --group benchmarks --group examples-ai
uv run python -m benchmarks.run_all
uv run pytest benchmarks/baselines/saga_tests.py
```
