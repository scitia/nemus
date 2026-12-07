# Getting Started

## Installation

Nemus uses **minimal core dependencies** (`pydantic` + `anyio`) and opt-in extras so you never install unused frameworks:

=== "Core Only (Workers, CLI, Standalone)"

    ```bash
    uv add nemus
    # or: pip install nemus
    ```

=== "With FastAPI"

    ```bash
    uv add "nemus[fastapi]"
    ```

=== "With FastAPI + OpenTelemetry + Prometheus"

    ```bash
    uv add "nemus[fastapi,observability]"
    ```

=== "Everything (Including Runnable Examples)"

    ```bash
    uv add "nemus[all]"
    ```

!!! note "Python Version"
    Nemus requires **Python 3.12+** and ships with a PEP 561 `py.typed` marker verified under `mypy --strict`.

---

## Step 1: Define Waypoints

Waypoints are the smallest reusable execution units. You can write them as lightweight functions via `@waypoint` (supporting both `async def` and blocking `def`) or as `Waypoint` subclasses when you want Saga `compensate()` methods or constructor-injected collaborators.

```python
from dataclasses import dataclass
from nemus import ExecutionContext, WaypointContractType, emission_point, waypoint


@dataclass
class OrderStore:
    normalized_sku: str = ""


@waypoint(name="normalize_sku", contract_type=WaypointContractType.TRANSFORM)
async def normalize_sku(raw_sku: str, ctx: ExecutionContext[OrderStore]) -> str:
    ctx.store.normalized_sku = raw_sku.strip().upper()
    return ctx.store.normalized_sku


@waypoint(name="price_sku", contract_type=WaypointContractType.POLICY)
def price_sku(sku: str, ctx: ExecutionContext[OrderStore]) -> float:
    return 199.0 if sku.startswith("PRO-") else 49.0


@emission_point(name="audit_price", contract_type=WaypointContractType.CLOSED_OUTPUT)
async def audit_price(price: float, ctx: ExecutionContext[OrderStore]) -> None:
    print(f"[{ctx.execution_id}] Priced {ctx.store.normalized_sku} -> {price}")
```

---

## Step 2: Assemble a `Flow`

`Flow.builder(...)` validates your graph **fail-fast** at `.build()` time (checking names, Pydantic schemas, resilience policies, and adjacent static type compatibility):

```python
from nemus import Flow, FlowEngine, ExecutionOptions

pricing_flow = (
    Flow.builder(
        name="sku_pricing",
        description="Normalize an SKU and compute its unit price.",
    )
    .start(normalize_sku, OrderStore)
    .then(price_sku)
    .emit(audit_price)
    .build()
)

engine = FlowEngine(ExecutionOptions.wait_for_all())
price = engine.run_sync(pricing_flow, "  pro-laptop  ")
assert price == 199.0
```

!!! tip "Per-Run Isolated Stores"
    Notice that `.start(normalize_sku, OrderStore)` takes the **factory callable** `OrderStore`, not an instance. `FlowEngine` instantiates a fresh `OrderStore()` on every execution so concurrent runs never leak mutable state.

---

## Step 3: Visualize Directly from Code

Because `Way` builds an immutable IR tree instead of opaque lambdas, you can inspect or export the diagram immediately:

```python
print(pricing_flow.to_mermaid())
```

---

## Step 4: Run the Full E-Commerce Reference App

The repository includes a complete 3-flow E-Commerce Process Forest (`order_checkout`, `order_refund`, `order_status`) backed by async SQLite (WAL mode), Saga inventory rollback, `RetryPolicy`, OpenTelemetry, and Prometheus:

```bash
uv sync --all-extras --dev
uv run uvicorn examples.ecommerce.app:app --reload --port 8000
```

Then open:

- **Swagger UI / OpenAPI** (business routes at `/api/v1/orders/...`): `http://127.0.0.1:8000/docs`
- **Process Forest Mermaid diagram**: `http://127.0.0.1:8000/_nemus/forest/mermaid`
- **Process Forest JSON IR**: `http://127.0.0.1:8000/_nemus/forest`
- **Prometheus metrics**: `http://127.0.0.1:8000/metrics`

For a second real-world example using **3-way `parallel`**, optional **`when`** refinement, **Qdrant** vector indexing with 2-level LIFO Saga rollback, OpenTelemetry `gen_ai.*` spans, and a standalone CLI (without FastAPI), see `examples/knowledge_hub/`.
