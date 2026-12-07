# Architecture & Process Forests

## Strict Acyclic Subpackage Isolation

Nemus enforces a hard, acyclic module hierarchy — verified continuously in CI by `tests/test_import_isolation.py` inside isolated Python subprocesses:

```mermaid
flowchart TD
    Flows["nemus.flows · Core (pydantic + anyio only)"]:::focal
    Testing["nemus.testing · FlowTestHarness"]:::mono
    ObsLog["nemus.observability.logging · stdlib"]:::mono
    ObsOTel["nemus.observability.tracing · nemus[otel]"]:::mono
    ObsProm["nemus.observability.metrics · nemus[prometheus]"]:::mono
    FastAPI["nemus.fastapi · nemus[fastapi]"]:::mono

    Testing --> Flows
    ObsLog --> Flows
    ObsOTel --> Flows
    ObsProm --> Flows
    FastAPI --> Flows
    FastAPI -. "structural MetricsRenderer protocol" .-> ObsProm

    classDef focal stroke:#199ceb,stroke-width:1.8px,fill:#199ceb12
    classDef mono stroke:#64748b,stroke-width:1.25px,fill:transparent
```

- Importing `nemus` or `nemus.flows` **never** imports `fastapi`, `starlette`, `opentelemetry`, or `prometheus_client`.
- `nemus.fastapi` **never** imports `nemus.observability` or `prometheus_client` (it accepts any object implementing the structural `MetricsRenderer` protocol for `/metrics`).

---

## Two Nested Graph Layers

### Layer 1: `Way[I, O, S]` — Immutable Executable Graph IR

Every combinator on `Way` constructs a frozen IR node (`WaypointNode`, `SequenceNode`, `BranchNode`, `ParallelNode`, `EmitNode`, `RetryNode`, `TimeoutNode`, `CompensationNode`, `IdentityNode`):

- **`.then(next_step)`** — sequential composition (`I -> O` then `O -> N`).
- **`Way.when(condition, positive, negative=None)`** — conditional branching with sync or async predicates accepting `(input,)` or `(input, ctx)`; omitting `negative` passes the input through unchanged.
- **`Way.parallel(a, b, ...)`** — 2-, 3-, 4-, or N-way structured concurrent fan-out/fan-in using Python 3.12 native `asyncio.TaskGroup()` (with AnyIO fallback) and automatic sibling cancellation on error.
- **`.emit(effect)`** — side-effect hook passing through `O` unchanged while honoring `ExecutionOptions.wait_for_side_effects`.
- **`.with_retry(policy)`**, **`.with_timeout(seconds)`**, **`.with_compensation(handler)`** — declarative resilience wrappers folded into graph badges.
- **`.override(target_name, replacement)`** — non-mutating tree rewrite substituting any nested node for isolated unit tests.

### Layer 2: `Flow[I, O, S]` & `FlowRegistry` — Process Forests

- **`Flow[I, O, S]`** binds an immutable `Way[I, O, S]` to a per-run `store_factory: Callable[[], S]` and optional Pydantic v2 `input_model` / `output_model`.
- **`FlowRegistry`** holds all flows in an application as a **Process Forest**, automatically indexing shared `Waypoints` and `EmissionPoints` (`registry.shared_waypoints()`, `registry.to_forest_graph()`, `registry.to_forest_mermaid()`).

---

## From a Focused Microservice to Multi-Domain Systems

The boundary for adopting Nemus is **process complexity, not total endpoint count**. Even a focused 2–3 flow microservice benefits immediately from flat cognitive complexity, declarative Sagas, zero-mock tests, and a connected Process Forest — and the exact same primitives scale cleanly to multi-team enterprise platforms with dozens of workflows.

### Connected Process Forest & Impact Analysis

In graph theory, a **forest** is a disjoint union of trees. An application built with Nemus naturally forms a Process Forest: independent domains remain separate components, while workflows that share domain steps converge explicitly inside `FlowRegistry`:

--8<-- "docs/assets/process-forest.svg"

Before modifying any shared step, engineers or CI/AI tools can query its exact blast radius deterministically:

```python
shared = registry.shared_waypoints()
print(shared["load_order"])      # ("order_refund", "order_status")
print(shared["persist_order"])   # ("order_checkout", "order_refund")
```

### Reusing Sub-Processes (`Way`) Across Flows

Because `Way` objects are immutable, you can extract entire multi-step sub-workflows (such as compliance checks, redaction, or enrichment) and compose them into multiple `Flow` definitions:

```python
from nemus import Flow, Way

compliance_way = (
    Way.from_waypoint(redact_pii)
    .parallel(check_sanctions, score_risk, name="compliance_checks")
    .when(needs_escalation, attach_reviewer, name="maybe_escalate")
)

onboarding_flow = (
    Flow.builder(name="customer_onboarding", input_model=OnboardingRequest)
    .start(load_applicant, OnboardingStore)
    .then(compliance_way)
    .then(activate_account)
    .build()
)
```

### Structuring Larger Applications & Incremental Adoption

For larger modular monoliths or multi-domain services, organize each bounded context cleanly while keeping cross-cutting steps in `shared/`:

```text
app/
├── shared/
│   └── waypoints/          # Reusable auth, redaction, audit & notification steps
├── domains/
│   ├── orders/             # models.py, stores.py, waypoints.py, flows.py
│   └── billing/            # models.py, stores.py, waypoints.py, flows.py
└── main.py                 # FastAPI + NemusExtension registering selected flows
```

You never have to rewrite an existing service: attach **`NemusExtension`** to an existing `FastAPI` app, keep trivial 1-step CRUD endpoints as plain FastAPI routes, and migrate complex multi-step workflows incrementally in the same app and OpenAPI schema.

---

## Contract Taxonomy (`WaypointContractType`)

Every waypoint or emission point can declare its domain role via `@waypoint_contract`, `@datapoint_contract`, `@waypoint`, or `@emission_point`:

| Contract Type | Responsibility | Typical Examples |
|---|---|---|
| `TRANSFORM` | Pure transformation or state persistence | Build entity, load aggregate, persist order |
| `DECISION` | Domain routing outcome | Auto-approve refund, flag manual review |
| `POLICY` | Invariant, compliance, or risk check | Validate order, fraud scoring |
| `CLOSED_OUTPUT` | Internal side effect | Audit ledger, internal event bus |
| `OPEN_OUTPUT` | External side effect | Customer email, outbound webhook |

---

## Execution Lifecycle

```mermaid
flowchart TD
    In(["Caller · FastAPI RestRoute or FlowEngine.run"]):::mono --> Val["Pydantic v2 Input Validation"]:::mono
    Val --> Ctx["Fresh ExecutionContext[S] · Store + resources"]:::mono
    Ctx --> Hooks["CompositeHooks · Trace, OTel, Prometheus, Logging"]:::mono
    Hooks --> IR["Execute Immutable IR Tree"]:::focal
    IR -- "Success" --> Done(["Return typed output O + ExecutionTrace"]):::mono
    IR -- "Failure / Timeout" --> Saga["Shielded LIFO Saga Compensations"]:::dashed
    Saga --> Err(["Raise FlowExecutionError / FlowTimeoutError"]):::dashed

    classDef focal stroke:#199ceb,stroke-width:1.8px,fill:#199ceb12
    classDef mono stroke:#64748b,stroke-width:1.25px,fill:transparent
    classDef dashed stroke:#64748b,stroke-width:1.25px,stroke-dasharray:4 3,fill:transparent
```
