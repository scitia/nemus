# Changelog

All notable changes to **Nemus** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-08

### Added

- **Core workflow graph engine (`nemus.flows`)** depending exclusively on `pydantic` and `anyio`:
  - Immutable `Way[I, O, S]` IR combinators: `.then()`, `.parallel()` (2, 3, 4, and N+ concurrent branches), `Way.when()` (with optional pass-through `negative=None`), `.emit()`, `.with_retry()`, `.with_timeout()`, `.with_compensation()`, and `.override()`.
  - `@waypoint`, `@emission_point`, `Waypoint`, and `EmissionPoint` abstractions with contract taxonomy (`WaypointContractType`).
  - Fluent `Flow.builder()` / `TypedFlowBuilder` (narrowing `input_model` and preserving concrete `Store` types across shared waypoints), `Flow`, and `FlowRegistry` (Process Forests).
  - Fail-fast startup validation (`validate_flow_definition`, `validate_ir_tree`).
  - Execution reliability: per-flow and per-node timeouts, exponential backoff + jitter `RetryPolicy`, automatic LIFO Saga rollbacks shielded against `CancelledError`, structured concurrency sibling cancellation, per-run isolated `Store`, and managed background `emit` draining on `aclose()`.
  - Runtime graph introspection and visualization (`FlowGraph`, `ProcessForestGraph`, Mermaid `flow_to_mermaid()` and `forest_to_mermaid()`).
- **Observability (`nemus.observability`)**:
  - Single `ExecutionHooks` protocol and `CompositeHooks`.
  - `StructuredLoggingHooks` (standard library `logging` + `contextvars`).
  - `OpenTelemetryHooks` (`nemus[otel]`) with active span propagation inside parallel branches and safe span cleanup on cancellation.
  - `PrometheusHooks` (`nemus[prometheus]`) with cached label handles.
- **FastAPI integration (`nemus.fastapi`, extra `nemus[fastapi]`)**:
  - `Nemus(FastAPI)` subclass and `NemusExtension` composition.
  - `RestRoute` mounting flows at exact business paths with full OpenAPI schemas and `Depends` → `ExecutionContext.resources` injection.
  - Secure-by-default `NemusSettings` (`expose_introspection=False`, `expose_error_details=False`, `expose_metrics=False`) with optional auth-protectable `/_nemus/*` introspection and `/metrics`.
- **Testing DX (`nemus.testing`)**:
  - `FlowTestHarness` with non-mutating `.override()`, `.with_resources()`, `.with_timeout()`, `.with_options()`, `.with_hooks()`, and deterministic `HarnessRun` assertions.
- **Documentation & Reference Examples**:
  - MkDocs Material documentation site with auto-generated API Reference (`mkdocstrings`).
  - Runnable E-Commerce (`examples/ecommerce/`) and Knowledge Hub RAG + Qdrant + OTel (`examples/knowledge_hub/`) reference applications and reproducible benchmark suites (`benchmarks/`).
