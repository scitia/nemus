# Architecture Invariants

These invariants are non-negotiable design boundaries for **Nemus**. Any pull request that violates them should be rejected or redesigned.

## 1. Strict Acyclic Subpackage Isolation

The module dependency graph must remain strictly acyclic (enforced automatically by `tests/test_import_isolation.py` in isolated Python subprocesses):

- **`nemus` / `nemus.flows` (core)** depends **only** on `pydantic` and `anyio`.
  - Importing `nemus` or `nemus.flows` must **never** import `fastapi`, `starlette`, `opentelemetry`, or `prometheus_client`.
- **`nemus.testing`** depends only on `nemus.flows`.
- **`nemus.observability.logging`** depends only on `nemus.flows` and the Python standard library.
- **`nemus.observability.tracing`** (`nemus[otel]`) and **`nemus.observability.metrics`** (`nemus[prometheus]`) depend only on `nemus.flows` and their respective optional SDKs.
- **`nemus.fastapi`** (`nemus[fastapi]`) depends only on `nemus.flows` and `fastapi`/`starlette`.
  - It must **never** import `nemus.observability` or `prometheus_client` directly (metrics rendering uses the structural `MetricsRenderer` protocol).

## 2. Immutable Executable Graph IR

- Every `Way` and `Flow` instance is **immutable**. Combinators (`.then()`, `.parallel()`, `Way.when()`, `.emit()`, `.with_retry()`, `.with_timeout()`, `.with_compensation()`, `.override()`) always return a new instance and never mutate existing graphs.
- Graph visualization (Mermaid & JSON) and fail-fast validation (`validate_flow_definition`) must operate directly on the executable IR — never on a separate, manually maintained metadata copy that can drift from runtime behavior.

## 3. Per-Run State Isolation

- Mutable per-run `Store` objects are instantiated per execution via `store_factory: Callable[[], S]` — never shared across concurrent runs.
- Per-request dependencies (database sessions, auth principals, clients) travel via `ExecutionContext.resources` rather than global singletons.

## 4. Reliability & Clean Resource Lifecycle

- Failures or timeouts in any `Way.parallel` branch must cancel sibling branches under structured concurrency.
- Saga compensations execute in **strict LIFO (reverse) order**; one failing compensation must not skip remaining compensations, and all errors must be preserved in `CompensationError`.
- Background `emit` side effects must be tracked by `SideEffectManager` and drained cleanly on `await engine.aclose()` with zero leaked tasks.

## 5. Unpolluted Business REST Routes

- `nemus.fastapi` mounts business `RestRoute` endpoints at the **exact paths** declared by the user (for example `POST /api/v1/orders/checkout`).
- Framework diagnostics live exclusively under the configurable, toggleable, and auth-protectable `introspection_prefix` (default `/_nemus`).
