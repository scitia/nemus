# API Reference

Every public module, class, function, type alias, and exception in **Nemus** is documented with Google-style docstrings verified by `ruff` (`pydocstyle`) and `tests/test_public_api.py`.

## Subpackage Map

| Subpackage | Extra | Description |
|---|---|---|
| [`nemus.flows`](flows.md) | *(core — always included)* | `Way`, `Waypoint`, `EmissionPoint`, `Flow`, `FlowBuilder`, `FlowRegistry`, `FlowEngine`, `ExecutionContext`, `RetryPolicy`, `ExecutionHooks`, Visualizer, Fail-Fast Validator |
| [`nemus.fastapi`](fastapi.md) | `nemus[fastapi]` | `Nemus`, `NemusExtension`, `RestRoute`, `NemusSettings`, OpenAPI route builder, Introspection & Metrics routers |
| [`nemus.observability`](observability.md) | `nemus[otel]`, `nemus[prometheus]` | `StructuredLoggingHooks` (stdlib), `OpenTelemetryHooks`, `PrometheusHooks` |
| [`nemus.testing`](testing.md) | *(core — always included)* | `FlowTestHarness`, `HarnessRun` assertions |
