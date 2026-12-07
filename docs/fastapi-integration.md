# FastAPI Integration

Install the FastAPI extra:

```bash
uv add "nemus[fastapi]"
```

Nemus offers **two idiomatic integration styles** so you can adopt Process Forests in both greenfield and existing FastAPI services.

---

## Style 1: Convenience Subclass — `Nemus(FastAPI)`

`Nemus` subclasses `FastAPI` directly, preserving 100% of FastAPI's API while adding `register_flow()`, `@app.flow()`, automatic lifespan graceful shutdown (`await engine.aclose()`), structured exception handlers, and optional introspection / metrics routers.

```python
from nemus.fastapi import Nemus, NemusSettings, RestRoute

app = Nemus(
    title="Orders API",
    nemus_settings=NemusSettings(
        wait_for_side_effects=True,
        expose_introspection=True,
        expose_metrics=True,
    ),
    hooks=(prom_hooks, otel_hooks),
)

app.register_flow(
    order_checkout_flow,
    rest_route=RestRoute(
        method="POST",
        path="/api/v1/orders/checkout",
        status_code=201,
        resources_dependency=get_resources,
    ),
)
```

---

## Style 2: Composition — `NemusExtension`

Attach Nemus to any existing `FastAPI` application without changing its class hierarchy:

```python
from fastapi import FastAPI
from nemus.fastapi import NemusExtension, NemusSettings, RestRoute

app = FastAPI(title="Existing Service")
nemus = NemusExtension(settings=NemusSettings(expose_introspection=False))
nemus.register_flow(
    order_checkout_flow,
    rest_route=RestRoute(method="POST", path="/api/v1/orders/checkout", status_code=201),
)
nemus.init_app(app)
```

---

## Business REST Paths & OpenAPI Generation

!!! info "Zero Framework Prefix on Business Routes"
    Business REST endpoints are mounted at the **exact `path` you declare** in `RestRoute` (for example `POST /api/v1/orders/checkout` or `GET /api/v1/orders/{order_id}`). Nemus never prepends `/_nemus/` to business endpoints.

- **`POST` / `PUT` / `PATCH`**: `flow.input_model` becomes the OpenAPI JSON request body; `flow.output_model` becomes `response_model`.
- **`GET` / `DELETE`**: each field of `flow.input_model` is mapped into native FastAPI path parameters (when `{field_name}` appears in `rest_route.path`) or query parameters with their Pydantic defaults.

---

## Per-Request Dependency Injection (`Depends` → `context.resources`)

Use `RestRoute(resources_dependency=...)` to inject per-request dependencies (such as database sessions, `current_user`, or HTTP clients — including `yield` dependencies with cleanup) into `ExecutionContext.resources`:

```python
from collections.abc import AsyncIterator
from typing import Any
from fastapi import Header


async def get_request_resources(
    x_tenant: str = Header(default="default"),
) -> AsyncIterator[dict[str, Any]]:
    session = await open_db_session()
    try:
        yield {"db": session, "tenant": x_tenant}
    finally:
        await session.close()
```

Inside any waypoint:

```python
tenant = context.get_resource("tenant", str)
db = context.get_resource("db")
```

---

## Securing Diagnostic Introspection (`/_nemus/*`)

Diagnostic routes (`/_nemus/flows`, `/_nemus/forest`, `/_nemus/forest/mermaid`, `/_nemus/flows/{name}/schema|graph|mermaid`) are **disabled by default** (`expose_introspection=False`) so internal process maps are never exposed accidentally in production. Opt in for development or protect them with FastAPI `Depends(...)`:

```python
from fastapi import Depends, Header, HTTPException
from nemus.fastapi import NemusSettings


def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
    if x_admin_token != "secret":
        raise HTTPException(status_code=403, detail="Admin token required")


settings = NemusSettings(
    expose_introspection=True,
    introspection_prefix="/_nemus",
    introspection_dependencies=(Depends(require_admin),),
)
```

---

## Structured HTTP Error Mapping

By default (`expose_error_details=False`), `500` and `504` responses return generic safe messages so internal database errors, URLs, or node names never leak to external clients. Set `NemusSettings(expose_error_details=True)` in local development to include exception messages, node names, and `compensation_errors` in the JSON payload.

| Nemus Exception | HTTP Status | JSON `error` Field |
|---|---|---|
| `FlowValidationError` | `422 Unprocessable Entity` | `flow_validation_error` |
| `FlowNotFoundError` | `404 Not Found` | `flow_not_found` |
| `FlowTimeoutError` | `504 Gateway Timeout` | `flow_timeout` |
| `CompensationError` | `500 Internal Server Error` | `compensation_error` |
| `FlowExecutionError` | `500 Internal Server Error` | `flow_execution_error` |
