<div class="nemus-hero">
  <img src="assets/nemus-icon.svg" alt="Nemus Logo" class="nemus-hero__logo" />
  <h1 class="nemus-hero__title">Nemus</h1>
  <p class="nemus-hero__subtitle">
    A Python framework for structuring complex business logic as clear, composable <strong>workflow graphs</strong>.
  </p>
</div>

*Nemus* (Latin for *woodland / sacred grove*) lets you model multi-step domain workflows as immutable, strongly typed, introspectable **process graphs** (`Way` & `Flow`) that share reusable execution units (`Waypoints` & `EmissionPoints`) across an entire **Process Forest** (`FlowRegistry`) — with built-in execution reliability, OpenTelemetry, Prometheus, and programmatic graph introspection for both engineers and AI coding agents.

---

## Why Nemus?

Measured on an identical 3-process E-Commerce domain (parallel checks, conditional routing, retry + timeout, LIFO Saga rollback, SQLite persistence, OpenTelemetry, Prometheus) against **Pure FastAPI**, **Django + Django Ninja**, and **LangGraph `StateGraph`**:

<div class="nemus-metrics">
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">1.67×</div>
    <div class="nemus-metric-card__label">Lower Peak Cognitive Complexity</div>
    <div class="nemus-metric-card__detail">Peak <code>6</code> (nesting <code>1</code>, total <code>13</code>) vs <code>10</code> (total <code>23</code>) in Pure FastAPI and <code>13</code> in LangGraph.</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">0.048 ms</div>
    <div class="nemus-metric-card__label">In-Process Engine Latency</div>
    <div class="nemus-metric-card__detail"><code>+9 µs</code> over raw Python (<code>0.039 ms</code>); <code>18.2×</code> faster than LangGraph (<code>0.869 ms</code> p50).</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">94%</div>
    <div class="nemus-metric-card__label">FastAPI HTTP Throughput</div>
    <div class="nemus-metric-card__detail"><code>962.7 RPS</code> (<code>p50 12.66 ms</code>) over real Uvicorn + SQLite WAL vs <code>1,023.8 RPS</code> raw FastAPI.</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">+0.14 ms</div>
    <div class="nemus-metric-card__label">Full Observability Tax</div>
    <div class="nemus-metric-card__detail"><code>ExecutionTrace</code> (<code>+7 µs</code>), Prometheus (<code>+9 µs</code>), and 11 OpenTelemetry spans (<code>+0.12 ms</code>) combined.</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">68% less</div>
    <div class="nemus-metric-card__label">AI-Agent Context</div>
    <div class="nemus-metric-card__detail"><code>865</code> tokens (Forest Mermaid) vs <code>2,724</code> in FastAPI; <code>20/20</code> deterministic <code>FlowRegistry</code> queries.</div>
  </div>
  <div class="nemus-metric-card">
    <div class="nemus-metric-card__value">0</div>
    <div class="nemus-metric-card__label">Leaked Tasks &amp; Orphan Vectors</div>
    <div class="nemus-metric-card__detail"><code>1,000</code> fault soak runs + <code>200</code> concurrent Docker Qdrant chaos runs (25% faults) with exact Saga cleanup.</div>
  </div>
</div>

See the full methodology, trade-offs, and raw tables in [Benchmarks](benchmarks.md).

---

## When to Use Nemus (and When Not To)

Nemus is a **lightweight, in-process workflow graph layer** designed to complement FastAPI (or standalone Python workers) without requiring an external orchestrator or message broker.

- **Use Nemus when** you have multi-step, request-scoped backend processes combining branching, concurrent I/O, retries, timeouts, Saga rollbacks, shared steps across flows, observability, and teams (or AI coding agents) that need a live map of how processes fit together.
- **Keep plain FastAPI / Django routes when** an endpoint is simple 1-step CRUD — wrapping trivial handlers in a workflow graph adds unnecessary boilerplate. Nemus coexists cleanly with regular FastAPI routes in the same application.
- **Use Temporal, DBOS, or Restate when** you need *durable execution* that survives server crashes or spans hours/days. Nemus runs **in-process** with zero external state infrastructure.
- **Use LangGraph or PydanticAI when** you are building autonomous, cyclic LLM agent loops rather than deterministic backend business workflows.

---

## Core Design Principles

1. **Ultra-lightweight Core (`nemus.flows`)** — Depends strictly on `pydantic` and `anyio`. Never imports FastAPI, OpenTelemetry, or Prometheus unless you opt in via extras.
2. **Immutable Executable Graph IR** — Every `.then()`, `.when()`, `.parallel()`, `.emit()`, `.with_retry()`, `.with_timeout()`, and `.with_compensation()` builds a frozen IR tree:
   - Fail-fast validation on `.build()` and `.register()`,
   - Auto-generated **Mermaid** & **JSON** diagrams for individual flows and the entire **Process Forest**,
   - Non-mutating `flow.override("node_name", stub)` for instant unit testing.
3. **Production Reliability Built In** — Per-flow and per-node timeouts, exponential backoff + jitter `RetryPolicy`, automatic **LIFO Saga rollback**, managed background `emit` lifecycle with FastAPI lifespan graceful shutdown, and per-run isolated `Store` + per-request `resources`.
4. **Native FastAPI Citizen (`nemus[fastapi]`)** — Exposes flows at your exact business REST paths (full OpenAPI/Swagger, `Depends` → `context.resources`) alongside optional auth-protected forest introspection (`/_nemus/*`) and Prometheus `/metrics`.

---

## 30-Second Quickstart

```python
from pydantic import BaseModel
from nemus import ExecutionContext, Flow, WaypointContractType, waypoint
from nemus.fastapi import Nemus, RestRoute


class GreetingRequest(BaseModel):
    name: str


class GreetingResponse(BaseModel):
    message: str


class GreetingStore:
    normalized_name: str = ""


@waypoint(name="normalize_name", contract_type=WaypointContractType.TRANSFORM)
async def normalize_name(
    req: GreetingRequest, ctx: ExecutionContext[GreetingStore]
) -> str:
    ctx.store.normalized_name = req.name.strip().title()
    return ctx.store.normalized_name


@waypoint(name="build_greeting", contract_type=WaypointContractType.TRANSFORM)
def build_greeting(
    name: str, ctx: ExecutionContext[GreetingStore]
) -> GreetingResponse:
    return GreetingResponse(message=f"Hello, {name}!")


greeting_flow = (
    Flow.builder(
        name="greeting_flow",
        description="Normalize a visitor name and produce a greeting.",
        input_model=GreetingRequest,
        output_model=GreetingResponse,
        tags=("Greetings",),
    )
    .start(normalize_name, GreetingStore)
    .then(build_greeting)
    .build()
)

app = Nemus(title="Nemus Quickstart")
app.register_flow(
    greeting_flow,
    rest_route=RestRoute(method="POST", path="/api/v1/greetings", status_code=200),
)
```

---

## Live Process Forest Preview

Every registered `FlowRegistry` renders its shared waypoints and flow topologies straight from source code:

```mermaid
flowchart TD
    C1["validate_order · POLICY"] --> C2(["fork: inventory & fraud"])
    C2 --> C3["reserve_inventory · saga"]
    C2 --> C4["assess_fraud_risk · retry(3), 2s"]
    C3 --> C5(["join"])
    C4 --> C5
    C5 --> C6{"is_high_risk?"}
    C6 -->|yes| C7["flag_manual_review · DECISION"]
    C6 -->|no| C8["schedule_dispatch · TRANSFORM"]
    C7 --> C9["persist_order · TRANSFORM"]
    C8 --> C9
    C9 -. emit .-> S2(["audit_emission · shared"])
    C9 -. emit .-> S3(["notification_emission · shared"])

    classDef emitNode stroke-dasharray: 5 4,stroke:#199ceb,fill:transparent
    class S2,S3 emitNode
```

---

## Where to Go Next

- [Getting Started](getting-started.md) — Install Nemus and build your first Process Forest.
- [Architecture & Process Forests](architecture.md) — Understand the two nested layers (`Way` + `Flow`) and strict module isolation.
- [Reliability & Observability](reliability-and-observability.md) — Configure timeouts, retries, Saga rollbacks, OpenTelemetry, and Prometheus.
- [Benchmarks](benchmarks.md) — Inspect reproducible measurements against FastAPI, Django Ninja, and LangGraph.
- [API Reference](reference/index.md) — Complete auto-generated reference from Google-style docstrings.
