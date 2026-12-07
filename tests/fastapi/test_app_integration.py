"""FastAPI integration tests: Nemus, NemusExtension, OpenAPI, Depends, auth."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from pydantic import BaseModel, Field

from nemus import (
    EmptyStore,
    ExecutionContext,
    Flow,
    FlowTimeoutError,
    Way,
    waypoint,
)
from nemus.fastapi import Nemus, NemusExtension, NemusSettings, RestRoute
from nemus.observability.metrics import PrometheusHooks


class EchoIn(BaseModel):
    text: str = Field(min_length=1)


class EchoOut(BaseModel):
    echoed: str
    tenant: str


class LookupIn(BaseModel):
    item_id: str
    uppercase: bool = False


class LookupOut(BaseModel):
    item_id: str
    label: str


def test_nemus_subclass_rest_routes_openapi_depends_and_introspection_auth() -> None:
    yield_closed: list[str] = []
    bg_done: list[str] = []

    async def get_resources(
        x_tenant: str = Header(default="default-tenant"),
    ) -> AsyncIterator[dict[str, Any]]:
        try:
            yield {"tenant": x_tenant}
        finally:
            yield_closed.append(x_tenant)

    def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
        if x_admin_token != "secret":
            raise HTTPException(status_code=403, detail="Admin token required")

    @waypoint(name="echo_step")
    async def echo_step(req: EchoIn, ctx: ExecutionContext[EmptyStore]) -> EchoOut:
        tenant = ctx.get_resource("tenant", str)
        return EchoOut(echoed=req.text, tenant=tenant)

    @waypoint(name="lookup_step")
    async def lookup_step(
        req: LookupIn, ctx: ExecutionContext[EmptyStore]
    ) -> LookupOut:
        label = req.item_id.upper() if req.uppercase else req.item_id
        return LookupOut(item_id=req.item_id, label=label)

    async def bg_emit(val: EchoOut, ctx: ExecutionContext[EmptyStore]) -> None:
        await asyncio.sleep(0.01)
        bg_done.append(val.echoed)

    prom = PrometheusHooks(registry=CollectorRegistry())

    app = Nemus(
        title="Test Nemus API",
        nemus_settings=NemusSettings(
            wait_for_side_effects=False,
            expose_introspection=True,
            introspection_dependencies=(Depends(require_admin),),
            expose_metrics=True,
        ),
        hooks=(prom,),
    )

    @app.flow(
        rest_route=RestRoute(
            method="POST",
            path="/api/v1/echo",
            status_code=201,
            resources_dependency=get_resources,
        )
    )
    def build_echo() -> Flow[EchoIn, EchoOut, EmptyStore]:
        return (
            Flow.builder(
                name="echo_flow",
                description="Echo text with tenant header",
                input_model=EchoIn,
                output_model=EchoOut,
                tags=("Echo",),
            )
            .start(echo_step, EmptyStore)
            .emit(bg_emit, name="bg_echo_audit")
            .build()
        )

    app.register_flow(
        Flow.builder(
            name="lookup_flow",
            input_model=LookupIn,
            output_model=LookupOut,
        )
        .start(lookup_step, EmptyStore)
        .build(),
        rest_route=RestRoute(method="GET", path="/api/v1/items/{item_id}"),
    )

    with TestClient(app) as client:
        # 1. Business REST paths have NO /_nemus prefix and full OpenAPI docs
        openapi = client.get("/openapi.json")
        assert openapi.status_code == 200
        paths = openapi.json()["paths"]
        assert "/api/v1/echo" in paths
        assert "/api/v1/items/{item_id}" in paths

        # 2. POST with Depends yield resource injection
        res = client.post(
            "/api/v1/echo",
            json={"text": "hello"},
            headers={"X-Tenant": "acme"},
        )
        assert res.status_code == 201
        assert res.json() == {"echoed": "hello", "tenant": "acme"}
        assert yield_closed == ["acme"]

        # 3. GET with path + query parameters mapped to Pydantic input_model
        get_res = client.get("/api/v1/items/abc?uppercase=true")
        assert get_res.status_code == 200
        assert get_res.json() == {"item_id": "abc", "label": "ABC"}

        # 4. Unknown route returns honest 404 (no silent catch-all swallowing!)
        assert client.get("/api/v1/does-not-exist").status_code == 404

        # 5. Introspection endpoints enforce auth dependency
        assert client.get("/_nemus/flows").status_code == 403
        flows_res = client.get("/_nemus/flows", headers={"X-Admin-Token": "secret"})
        assert flows_res.status_code == 200
        assert flows_res.json()["count"] == 2

        forest_mermaid = client.get(
            "/_nemus/forest/mermaid", headers={"X-Admin-Token": "secret"}
        )
        assert forest_mermaid.status_code == 200
        assert "flowchart LR" in forest_mermaid.text

        schema_res = client.get(
            "/_nemus/flows/echo_flow/schema", headers={"X-Admin-Token": "secret"}
        )
        assert schema_res.status_code == 200
        assert "properties" in schema_res.json()

        graph_res = client.get(
            "/_nemus/flows/echo_flow/graph", headers={"X-Admin-Token": "secret"}
        )
        assert graph_res.status_code == 200
        assert graph_res.json()["flow_name"] == "echo_flow"

        assert (
            client.get(
                "/_nemus/flows/missing/schema", headers={"X-Admin-Token": "secret"}
            ).status_code
            == 404
        )
        assert (
            client.get(
                "/_nemus/flows/missing/graph", headers={"X-Admin-Token": "secret"}
            ).status_code
            == 404
        )
        assert (
            client.get(
                "/_nemus/flows/missing/mermaid", headers={"X-Admin-Token": "secret"}
            ).status_code
            == 404
        )

        # 6. Prometheus /metrics endpoint works
        metrics_res = client.get("/metrics")
        assert metrics_res.status_code == 200
        assert "nemus_flow_executions_total" in metrics_res.text

        assert len(app.flow_registry) == 2
        assert app.flow_engine is app.nemus.engine

    # 7. Exiting TestClient triggers lifespan shutdown -> drains background emit!
    assert bg_done == ["hello"]


def test_nemus_extension_composition_and_error_status_codes() -> None:
    app = FastAPI(title="Composed FastAPI App")
    # Default settings: expose_introspection=False and expose_error_details=False
    ext = NemusExtension(settings=NemusSettings(timeout_seconds=0.05))

    @waypoint(name="slow_op")
    async def slow_op(_x: Any, ctx: ExecutionContext[EmptyStore]) -> dict[str, str]:
        await asyncio.sleep(0.5)
        return {"ok": "never"}

    @waypoint(name="boom_op")
    async def boom_op(_x: Any, ctx: ExecutionContext[EmptyStore]) -> dict[str, str]:
        raise RuntimeError("secret_db_password=hunter2")

    @waypoint(
        name="bad_saga_step",
        compensate=lambda _i, _o, _c: (_ for _ in ()).throw(
            RuntimeError("internal_saga_secret")
        ),
    )
    async def bad_saga_step(_x: Any, ctx: ExecutionContext[EmptyStore]) -> str:
        return "ok"

    ext.register_flow(
        Flow.builder(name="timeout_flow").start(slow_op, EmptyStore).build(),
        rest_route=RestRoute(method="POST", path="/slow"),
    )
    ext.register_flow(
        Flow.builder(name="error_flow")
        .start(Way.from_waypoint(boom_op), EmptyStore)
        .build(),
        rest_route=RestRoute(method="POST", path="/boom"),
    )
    ext.register_flow(
        Flow.builder(name="comp_error_flow")
        .start(bad_saga_step, EmptyStore)
        .then(boom_op)
        .build(),
        rest_route=RestRoute(method="POST", path="/comp-boom"),
    )
    ext.init_app(app)

    with TestClient(app, raise_server_exceptions=False) as client:
        # Introspection is disabled by default -> 404
        assert client.get("/_nemus/flows").status_code == 404

        # FlowTimeoutError -> 504 with safe generic message (no internal node leak)
        t_res = client.post("/slow", json={})
        assert t_res.status_code == 504
        assert t_res.json() == {
            "error": "flow_timeout",
            "message": "Flow execution timed out",
        }

        # FlowExecutionError -> 500 without leaking raw exception message
        e_res = client.post("/boom", json={})
        assert e_res.status_code == 500
        assert e_res.json() == {
            "error": "flow_execution_error",
            "message": "Internal flow execution error",
        }
        assert "hunter2" not in e_res.text

        # CompensationError -> 500 without leaking internal compensation errors
        c_res = client.post("/comp-boom", json={})
        assert c_res.status_code == 500
        assert c_res.json() == {
            "error": "compensation_error",
            "message": "Internal flow execution error",
        }
        assert "internal_saga_secret" not in c_res.text

    # Opt-in debug mode: expose_error_details=True includes full diagnostic payload
    debug_app = Nemus(
        nemus_settings=NemusSettings(
            timeout_seconds=0.05,
            expose_error_details=True,
        )
    )
    debug_app.register_flow(
        Flow.builder(name="debug_timeout").start(slow_op, EmptyStore).build(),
        rest_route=RestRoute(method="POST", path="/slow"),
    )
    debug_app.register_flow(
        Flow.builder(name="debug_boom").start(boom_op, EmptyStore).build(),
        rest_route=RestRoute(method="POST", path="/boom"),
    )
    debug_app.register_flow(
        Flow.builder(name="debug_comp")
        .start(bad_saga_step, EmptyStore)
        .then(boom_op)
        .build(),
        rest_route=RestRoute(method="POST", path="/comp-boom"),
    )
    with TestClient(debug_app, raise_server_exceptions=False) as debug_client:
        dt = debug_client.post("/slow", json={})
        assert dt.status_code == 504
        assert dt.json()["node"] == "debug_timeout"

        de = debug_client.post("/boom", json={})
        assert de.status_code == 500
        assert "hunter2" in de.json()["message"]
        assert de.json()["node"] == "boom_op"

        dc = debug_client.post("/comp-boom", json={})
        assert dc.status_code == 500
        assert "bad_saga_step" in dc.json()["compensation_errors"]

    assert issubclass(FlowTimeoutError, Exception)
