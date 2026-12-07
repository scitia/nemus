# Testing & Developer Experience

## Fail-Fast Startup Validation

`FlowBuilder.build()` and `FlowRegistry.register()` run `validate_flow_definition()` immediately at startup, catching mistakes before production traffic arrives:

- Empty flow, waypoint, or emission names (`FlowDefinitionError`),
- Duplicate flow names in a `FlowRegistry`,
- Non-positive timeouts or invalid `RetryPolicy` parameters,
- Unserializable Pydantic `input_model` / `output_model` JSON Schemas,
- Incompatible static types between adjacent steps in `.then()` (when concrete type hints are declared).

---

## Non-Mutating Node Substitution (`flow.override`)

Because `Way` is an immutable IR tree, any nested waypoint or emission point — even inside `parallel`, `when`, `retry`, or `timeout` — can be swapped out without mutating the original `Flow`:

```python
overridden_flow = checkout_flow.override("persist_order", fake_failing_persist)
```

If `"persist_order"` does not exist in the flow, `override()` fails immediately with `FlowDefinitionError` so test typos are caught instantly.

---

## `FlowTestHarness`

`FlowTestHarness` combines `.override()`, `.with_resources()`, `.with_timeout()`, `.with_options()`, and `.with_hooks()` with deterministic assertions on both **success** and **failure** runs (capturing `ExecutionTrace` even when a flow raises):

```python
import pytest
from nemus import FlowExecutionError
from nemus.testing import FlowTestHarness


@pytest.mark.asyncio
async def test_saga_compensates_inventory_on_persist_failure() -> None:
    inventory = InventoryService({"SKU-LAPTOP": 10})

    async def failing_persist(_order, _ctx):
        raise RuntimeError("database disk full")

    harness = (
        FlowTestHarness(build_order_checkout_flow())
        .override("persist_order", failing_persist)
        .with_resources(
            {
                "order_repo": repo,
                "inventory": inventory,
                "fraud_service": FraudScoringService(),
                "audit_log": AuditLogCollector(),
                "notifier": NotificationCollector(),
            }
        )
    )

    run = await harness.run(sample_checkout_request)

    run.assert_failed(FlowExecutionError)
    run.assert_compensated("reserve_inventory")
    assert inventory.available("SKU-LAPTOP") == 10
```

### Available `HarnessRun` Assertions

- `run.assert_succeeded() -> O`
- `run.assert_failed(expected_error=Exception) -> BaseException`
- `run.assert_node_executed(node_name)` / `run.assert_node_not_executed(node_name)`
- `run.assert_branch_taken(branch_name, "positive" | "negative")`
- `run.assert_compensated(node_name)`
- `run.assert_retried(node_name, min_attempts=1)`
- `run.assert_no_side_effect_errors()`
