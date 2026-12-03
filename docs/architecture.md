# Architecture & Process Forests

## Strict Acyclic Subpackage Isolation

Nemus enforces a hard, acyclic module hierarchy — verified continuously in CI by `tests/test_import_isolation.py` inside isolated Python subprocesses:

```mermaid
flowchart TD
    Flows["nemus.flows (Core: pydantic + anyio ONLY)"]
    Testing["nemus.testing (FlowTestHarness, assertions)"]
    ObsLog["nemus.observability.logging (stdlib logging + contextvars)"]
    ObsOTel["nemus.observability.tracing (extra: nemus[otel])"]
    ObsProm["nemus.observability.metrics (extra: nemus[prometheus])"]
    FastAPI["nemus.fastapi (extra: nemus[fastapi])"]

    Testing --> Flows
    ObsLog --> Flows
    ObsOTel --> Flows
    ObsProm --> Flows
    FastAPI --> Flows
    FastAPI -. "structural MetricsRenderer protocol" .-> ObsProm
```

- Importing `nemus` or `nemus.flows` **never** imports `fastapi`, `starlette`, `opentelemetry`, or `prometheus_client`.
- `nemus.fastapi` **never** imports `nemus.observability` or `prometheus_client` (it accepts any object implementing the structural `MetricsRenderer` protocol for `/metrics`).

---

## Two Nested Graph Layers

### Layer 1: `Way[I, O, S]` — Immutable Executable Graph IR

Every combinator on `Way` constructs a frozen IR node (`WaypointNode`, `SequenceNode`, `BranchNode`, `ParallelNode`, `EmitNode`, `RetryNode`, `TimeoutNode`, `CompensationNode`, `IdentityNode`):

- **`.then(next_step)`** — sequential composition (`I -> O` then `O -> N`).
- **`Way.when(condition, positive, negative)`** — conditional branching with sync or async predicates accepting `(input,)` or `(input, ctx)`.
- **`Way.parallel(left, right)`** — structured concurrent fan-out/fan-in using Python 3.12 native `asyncio.TaskGroup()` (with AnyIO fallback) and automatic sibling cancellation on error.
- **`.emit(effect)`** — side-effect hook passing through `O` unchanged while honoring `ExecutionOptions.wait_for_side_effects`.
- **`.with_retry(policy)`**, **`.with_timeout(seconds)`**, **`.with_compensation(handler)`** — declarative resilience wrappers folded into graph badges.
- **`.override(target_name, replacement)`** — non-mutating tree rewrite substituting any nested node for isolated unit tests.

### Layer 2: `Flow[I, O, S]` & `FlowRegistry` — Process Forests

- **`Flow[I, O, S]`** binds an immutable `Way[I, O, S]` to a per-run `store_factory: Callable[[], S]` and optional Pydantic v2 `input_model` / `output_model`.
- **`FlowRegistry`** holds all flows in an application as a **Process Forest**, automatically indexing shared `Waypoints` and `EmissionPoints` (`registry.shared_waypoints()`, `registry.to_forest_graph()`, `registry.to_forest_mermaid()`).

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
    In["Caller (FastAPI RestRoute or FlowEngine.run)"] --> Val["Pydantic v2 Input Validation"]
    Val --> Ctx["Allocate fresh ExecutionContext[S] (fresh Store + per-request resources)"]
    Ctx --> Hooks["CompositeHooks (Trace + OTel + Prometheus + Logging)"]
    Ctx --> IR["Interpret Immutable IR Tree"]
    IR -- "Success" --> Done["Return typed output O + ExecutionTrace"]
    IR -- "Failure / Timeout" --> Saga["Pop & await Saga Compensations in strict LIFO order"]
    Saga --> Err["Raise FlowExecutionError / FlowTimeoutError / CompensationError"]
```
