# Reliability & Observability

## Execution Reliability

### Timeouts & Structured Cancellation

Set a flow-wide timeout in `ExecutionOptions` or node-local timeouts via `.with_timeout(seconds)` / `Waypoint.timeout_seconds`:

```python
from nemus import ExecutionOptions, FlowEngine, Way

# Node-level timeout (wrapped inside retry so every retry gets a fresh budget)
protected = Way.from_waypoint(score_fraud).with_timeout(2.0)

# Flow-level timeout
engine = FlowEngine(ExecutionOptions(timeout_seconds=5.0))
```

Inside `Way.parallel(a, b, ...)`, all branches execute concurrently under structured concurrency (`asyncio.TaskGroup` on asyncio, `anyio.create_task_group` otherwise). If any branch fails or times out, all sibling branches are cancelled immediately.

---

### Exponential Backoff + Jitter (`RetryPolicy`)

```python
from nemus import RetryPolicy, waypoint


@waypoint(
    name="assess_fraud_risk",
    retry=RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=0.05,
        backoff_factor=2.0,
        max_delay_seconds=5.0,
        jitter=True,
        retry_on=(TimeoutError, ConnectionError),
    ),
    timeout_seconds=2.0,
)
async def assess_fraud_risk(order, ctx):
    ...
```

For failed attempt `k >= 1`, the raw delay is computed as:

```text
raw_delay = min(initial_delay_seconds * (backoff_factor ** (k - 1)), max_delay_seconds)
```

When `jitter=True`, sleep duration is sampled uniformly from `[0.5 * raw_delay, raw_delay]`.

---

### Automatic Saga Rollback (LIFO Compensations)

Implement `compensate(input_data, output_data, context)` on a `Waypoint` subclass, pass `compensate=...` to `@waypoint`, or wrap a sub-path with `.with_compensation(handler)`:

```python
from nemus import ExecutionContext, Waypoint


class ReserveInventoryWaypoint(Waypoint[CheckoutRequest, dict[str, int], CheckoutStore]):
    async def handle(self, req: CheckoutRequest, ctx: ExecutionContext[CheckoutStore]) -> dict[str, int]:
        inventory = ctx.get_resource("inventory", InventoryService)
        return await inventory.reserve(req.items)

    async def compensate(
        self,
        req: CheckoutRequest,
        reserved: dict[str, int],
        ctx: ExecutionContext[CheckoutStore],
    ) -> None:
        inventory = ctx.get_resource("inventory", InventoryService)
        await inventory.release(reserved)
```

When any downstream step fails or times out:

1. `FlowEngine` executes compensations inside `anyio.CancelScope(shield=True)` so an outer cancellation (for example a timeout or client disconnect) cannot abort in-progress rollbacks mid-cleanup.
2. All completed compensations are popped and awaited in **strict LIFO (reverse) order**.
3. Even if one compensation raises an error, **all remaining compensations still execute** to maximize cleanup.
4. Compensation failures are aggregated into `CompensationError(cause=root_error, compensation_errors={...})` so neither the root cause nor rollback errors are lost.

---

### Safe Side Effects (`emit`) & Graceful Shutdown

- **`wait_for_side_effects=True`**: `emit` handlers are awaited inline before returning.
- **`wait_for_side_effects=False`**: `emit` handlers are spawned on `SideEffectManager` and drained cleanly during `await engine.aclose()` (automatically wired into FastAPI's lifespan shutdown).
- Exceptions raised by side effects are reported via `ExecutionHooks.on_side_effect_error` and recorded in `ExecutionTrace.side_effect_errors()` without corrupting the main response or leaking unhandled tasks.

---

## Observability (`ExecutionHooks`)

All telemetry plugs into the single `ExecutionHooks` protocol — keeping core engine execution clean while supporting arbitrary combinations via `CompositeHooks`:

=== "OpenTelemetry (`nemus[otel]`)"

    ```python
    from nemus import FlowEngine
    from nemus.observability.tracing import OpenTelemetryHooks

    engine = FlowEngine(hooks=(OpenTelemetryHooks(tracer_name="orders-service"),))
    ```

    Emits nested `nemus.flow.<name>`, `nemus.node.<name>`, and `nemus.compensation.<name>` spans with semantic attributes (`nemus.flow.name`, `nemus.execution.id`, `nemus.node.kind`, `nemus.contract.type`, `nemus.branch.taken`, `nemus.compensation.status`) and `nemus.retry` / `nemus.side_effect_error` events.

=== "Prometheus (`nemus[prometheus]`)"

    ```python
    from prometheus_client import CollectorRegistry
    from nemus.fastapi import Nemus, NemusSettings
    from nemus.observability.metrics import PrometheusHooks

    prom = PrometheusHooks(registry=CollectorRegistry(), namespace="nemus")
    app = Nemus(
        nemus_settings=NemusSettings(expose_metrics=True),
        hooks=(prom,),
    )
    ```

    Exports 7 labeled metrics with cached child handles for near-zero recording overhead:
    `nemus_flow_executions_total`, `nemus_flow_duration_seconds`, `nemus_node_executions_total`, `nemus_node_duration_seconds`, `nemus_node_retries_total`, `nemus_compensations_total`, `nemus_side_effect_errors_total`.

=== "Structured Logging (Stdlib)"

    ```python
    from nemus import FlowEngine
    from nemus.observability import StructuredLoggingHooks, get_logging_context

    engine = FlowEngine(hooks=(StructuredLoggingHooks(),))
    ```

    Populates `contextvars` (`current_execution_id`, `current_flow_name`, `current_node_name`) across `parallel` branches and synchronous worker threads, and attaches `nemus_*` fields to standard library `logging` records.
