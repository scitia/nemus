<p align="center">
  <img src="https://scitia.github.io/nemus/assets/nemus-icon.svg" alt="Nemus" width="150" />
</p>

<h1 align="center">Nemus</h1>

<p align="center">
  <strong>A Python framework for structuring complex business logic as clear, composable workflow graphs.</strong>
</p>

<p align="center">
  <a href="https://scitia.github.io/nemus/getting-started/">Getting Started</a> ·
  <a href="https://scitia.github.io/nemus/architecture/">Architecture</a> ·
  <a href="https://scitia.github.io/nemus/benchmarks/">Benchmarks</a> ·
  <a href="https://scitia.github.io/nemus/reference/">API Reference</a>
</p>

<br />

> **Looking for something else?**
> - For trivial single-step CRUD endpoints, plain FastAPI or Django handlers need less boilerplate — Nemus coexists with regular FastAPI routes in the same app.
> - For long-running *durable* workflows that must survive process crashes across hours or days, use [Temporal](https://temporal.io/), [DBOS](https://www.dbos.dev/), or [Restate](https://restate.dev/). Nemus runs **in-process** with zero external broker or state database.
> - For autonomous, cyclic LLM agent loops, use [LangGraph](https://www.langchain.com/langgraph) or [PydanticAI](https://ai.pydantic.dev/).

## Highlights

- **Minimal core (`nemus.flows`)** — depends strictly on `pydantic` and `anyio`; never imports FastAPI, OpenTelemetry, or Prometheus unless you opt in.
- **Immutable executable graph IR** — compose workflows with `.then()`, `.parallel()`, `Way.when()`, `.emit()`, `.with_retry()`, `.with_timeout()`, and `.with_compensation()` while retaining full [runtime graph introspection](https://scitia.github.io/nemus/architecture/) (Mermaid & JSON).
- **Production reliability built in** — per-flow and per-node timeouts, exponential backoff + jitter [`RetryPolicy`](https://scitia.github.io/nemus/reliability-and-observability/), automatic **LIFO Saga rollbacks**, structured concurrency cancellation, and safe background `emit` draining on shutdown.
- **First-class observability** — single `ExecutionHooks` protocol powering built-in `ExecutionTrace`, [OpenTelemetry](https://scitia.github.io/nemus/reliability-and-observability/) (`nemus[otel]`), [Prometheus](https://scitia.github.io/nemus/reliability-and-observability/) (`nemus[prometheus]`), and `contextvars` structured logging.
- **Zero-mock failure testing** — fail-fast startup validation plus non-mutating `flow.override("node", stub)` and [`FlowTestHarness`](https://scitia.github.io/nemus/testing-and-dx/) to test retries, branches, and Saga rollbacks without `unittest.mock.patch`.
- **Native FastAPI integration** — expose flows at your exact business REST paths via [`Nemus(FastAPI)` or `NemusExtension`](https://scitia.github.io/nemus/fastapi-integration/) with full OpenAPI schemas, `Depends` → `context.resources` wiring, and optional protected `/_nemus/*` introspection.
- **Strictly typed** — Python 3.12+ with PEP 561 `py.typed`, verified under `mypy --strict`.

## Install

Requires **Python 3.12+**.

```bash
# Core workflow graph engine (pydantic + anyio only)
uv add nemus

# With FastAPI integration
uv add "nemus[fastapi]"

# With FastAPI + OpenTelemetry + Prometheus
uv add "nemus[fastapi,observability]"
```

*(Works identically with `pip install`.)*

## Take a peek

Compose reusable, typed waypoints — with declarative retries, timeouts, and Saga compensations — into an introspectable workflow graph:

```python
from nemus import Flow, FlowEngine, Way

checkout_flow = (
    Flow.builder(name="order_checkout", description="Validate, check risk, reserve stock, and route fulfillment.")
    .start(validate_order, CheckoutStore)
    .parallel(reserve_inventory, assess_fraud_risk, name="inventory_and_fraud")
    .then(Way.when(is_high_risk, flag_manual_review, schedule_dispatch, name="is_high_risk"))
    .emit(audit_order)
    .build()
)

# Execute in-process, export a live Mermaid diagram, or mount on FastAPI
status = await FlowEngine().run(checkout_flow, order, resources=resources)
print(checkout_flow.to_mermaid())
```

See [Getting Started](https://scitia.github.io/nemus/getting-started/) for full runnable waypoints and policies, [FastAPI Integration](https://scitia.github.io/nemus/fastapi-integration/) for mounting flows onto REST routes, and [Testing & DX](https://scitia.github.io/nemus/testing-and-dx/) for zero-mock failure testing with `FlowTestHarness`.

## Benchmarks

Measured on an identical 3-process E-Commerce specification (parallel checks, conditional routing, retries, timeouts, LIFO Saga rollback, SQLite WAL, OpenTelemetry, Prometheus) across 3 interleaved rounds against **Pure FastAPI**, **Django + Django Ninja**, and **LangGraph**:

- **Lower Cognitive Complexity (SonarSource spec)** — total `13`, peak `6` (max nesting `1`, Maintainability Index `50.58`) vs total `23` / peak `10` (nesting `3`) in Pure FastAPI, `30` / `7` in Django, and `22` / `13` in LangGraph.
- **0.048 ms in-process graph execution** — `+9 µs` overhead over raw `asyncio.gather` (`0.039 ms`) and **18.2× faster** than LangGraph (`0.869 ms` p50).
- **94% of raw FastAPI throughput under real I/O** — `962.7 RPS` (`p50 12.66 ms`, `p99 42.77 ms`) over real Uvicorn + on-disk SQLite WAL (`1,800` requests) vs `1,023.8 RPS` hand-written FastAPI, `895.7 RPS` Django Ninja, and `894.7 RPS` LangGraph.
- **+0.14 ms full observability tax** — `ExecutionTrace` (`+7 µs`), `PrometheusHooks` (`+9 µs`), and `OpenTelemetryHooks` (11 spans, `+0.12 ms`) combined.
- **68% smaller AI-agent context** — `865` tokens (Process Forest Mermaid) vs `2,724` in FastAPI (`tiktoken` `o200k_base`), plus `20/20` deterministic architecture & impact queries via `FlowRegistry` without an LLM.
- **0 leaked tasks & 0 orphaned Qdrant vectors** across `1,000` fault soak runs and `200` concurrent Docker Qdrant chaos runs (25% post-upsert faults).

Read the full multi-round methodology, SLOC trade-offs, and reproduction steps in [Benchmarks](https://scitia.github.io/nemus/benchmarks/).

## Documentation

- [Getting Started](https://scitia.github.io/nemus/getting-started/) — installation, waypoints, flows, and running the example app
- [Architecture & Process Forests](https://scitia.github.io/nemus/architecture/) — subpackage isolation, `Way` IR, `FlowRegistry`, and contract taxonomy
- [FastAPI Integration](https://scitia.github.io/nemus/fastapi-integration/) — `Nemus(FastAPI)`, `NemusExtension`, `RestRoute`, `Depends` injection, and `/_nemus/*` security
- [Reliability & Observability](https://scitia.github.io/nemus/reliability-and-observability/) — timeouts, retries, Saga rollbacks, side-effect draining, OpenTelemetry, Prometheus, and structured logging
- [Testing & Developer Experience](https://scitia.github.io/nemus/testing-and-dx/) — fail-fast validation, `flow.override()`, and `FlowTestHarness`
- [Benchmarks](https://scitia.github.io/nemus/benchmarks/) — reproducible runtime, complexity, and agentic context benchmarks
- [API Reference](https://scitia.github.io/nemus/reference/) — auto-generated reference from Google-style docstrings

## Local Example & Development

```bash
uv sync --all-extras --dev --group docs
uv run uvicorn examples.ecommerce.app:app --reload --port 8000  # Swagger: /docs, Mermaid: /_nemus/forest/mermaid
uv run mkdocs serve                                             # Local docs site
./scripts/check.sh                                              # mypy --strict, ruff, pytest + coverage
```

## License

[MIT](https://github.com/scitia/nemus/blob/main/LICENSE)
