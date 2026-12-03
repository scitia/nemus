"""FastAPI route builders for business flows, forest introspection, and metrics.

Generates native FastAPI endpoints with full OpenAPI input/output schemas from
``Flow`` definitions, mounts optional protected ``/_nemus/*`` Process Forest
introspection endpoints, and optionally exposes a Prometheus ``/metrics`` route
without importing ``prometheus_client`` directly.
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from typing import Any, Protocol, runtime_checkable

from fastapi import APIRouter, Depends, HTTPException, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

from nemus.fastapi.config import NemusSettings, RestRoute
from nemus.flows.builder import Flow, FlowRegistry
from nemus.flows.engine import FlowEngine
from nemus.flows.execution import FlowNotFoundError


@runtime_checkable
class MetricsRenderer(Protocol):
    """Structural protocol satisfied by ``PrometheusHooks`` for ``/metrics``."""

    def render_latest(self) -> tuple[bytes, str]:
        """Return ``(payload_bytes, content_type)`` for HTTP exposition."""


def _build_body_endpoint(
    flow: Flow[Any, Any, Any],
    engine: FlowEngine,
    rest_route: RestRoute,
) -> Any:
    """Build a FastAPI handler accepting a Pydantic JSON body + optional resources."""
    input_model = flow.input_model
    resources_dep = rest_route.resources_dependency

    async def endpoint(**kwargs: Any) -> Any:
        payload = kwargs.get("payload")
        resources: Mapping[str, Any] | None = kwargs.get("_nemus_resources")
        return await engine.run(flow, payload, resources=resources)

    params: list[inspect.Parameter] = []
    annotations: dict[str, Any] = {}

    if input_model is not None:
        params.append(
            inspect.Parameter(
                "payload",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                annotation=input_model,
            )
        )
        annotations["payload"] = input_model
    else:
        params.append(
            inspect.Parameter(
                "payload",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=None,
                annotation=dict[str, Any] | None,
            )
        )
        annotations["payload"] = dict[str, Any] | None

    if resources_dep is not None:
        params.append(
            inspect.Parameter(
                "_nemus_resources",
                inspect.Parameter.KEYWORD_ONLY,
                default=Depends(resources_dep),
                annotation=Mapping[str, Any],
            )
        )
        annotations["_nemus_resources"] = Mapping[str, Any]

    endpoint.__signature__ = inspect.Signature(params)  # type: ignore[attr-defined]
    endpoint.__annotations__ = annotations
    endpoint.__name__ = f"nemus_route_{flow.name}"
    endpoint.__doc__ = rest_route.summary or flow.description or None
    return endpoint


def _build_params_endpoint(
    flow: Flow[Any, Any, Any],
    engine: FlowEngine,
    rest_route: RestRoute,
) -> Any:
    """Build a FastAPI GET/DELETE handler mapping path & query params to input_model."""
    input_model = flow.input_model
    resources_dep = rest_route.resources_dependency

    async def endpoint(**kwargs: Any) -> Any:
        resources: Mapping[str, Any] | None = kwargs.pop("_nemus_resources", None)
        payload: Any = kwargs
        return await engine.run(flow, payload, resources=resources)

    params: list[inspect.Parameter] = []
    annotations: dict[str, Any] = {}

    if input_model is not None and issubclass(input_model, BaseModel):
        for field_name, field_info in input_model.model_fields.items():
            annotation = field_info.annotation or Any
            if field_info.is_required():
                default: Any = inspect.Parameter.empty
            else:
                default = field_info.default
            params.append(
                inspect.Parameter(
                    field_name,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=default,
                    annotation=annotation,
                )
            )
            annotations[field_name] = annotation

    if resources_dep is not None:
        params.append(
            inspect.Parameter(
                "_nemus_resources",
                inspect.Parameter.KEYWORD_ONLY,
                default=Depends(resources_dep),
                annotation=Mapping[str, Any],
            )
        )
        annotations["_nemus_resources"] = Mapping[str, Any]

    endpoint.__signature__ = inspect.Signature(params)  # type: ignore[attr-defined]
    endpoint.__annotations__ = annotations
    endpoint.__name__ = f"nemus_route_{flow.name}"
    endpoint.__doc__ = rest_route.summary or flow.description or None
    return endpoint


def register_rest_route_for_flow(
    router: APIRouter,
    flow: Flow[Any, Any, Any],
    engine: FlowEngine,
    rest_route: RestRoute,
) -> None:
    """Attach a strongly-typed FastAPI REST route executing ``flow``.

    For ``POST``, ``PUT``, and ``PATCH`` methods, ``flow.input_model`` becomes
    the OpenAPI JSON request body. For ``GET`` and ``DELETE`` methods, each
    field of ``flow.input_model`` is exposed as a native FastAPI path or query
    parameter (path parameter if ``{field}`` appears in ``rest_route.path``).

    Args:
        router: Target ``APIRouter`` receiving the route.
        flow: ``Flow`` executed when this endpoint is invoked.
        engine: ``FlowEngine`` running the flow.
        rest_route: Declarative ``RestRoute`` binding metadata.
    """
    if rest_route.method in {"GET", "DELETE"}:
        endpoint = _build_params_endpoint(flow, engine, rest_route)
    else:
        endpoint = _build_body_endpoint(flow, engine, rest_route)

    tags: list[str] = list(rest_route.tags or flow.tags)
    router.add_api_route(
        path=rest_route.path,
        endpoint=endpoint,
        methods=[rest_route.method],
        response_model=flow.output_model,
        status_code=rest_route.status_code,
        summary=rest_route.summary or flow.description or flow.name,
        tags=tags if tags else None,  # type: ignore[arg-type]
        dependencies=list(rest_route.dependencies),
        name=flow.name,
    )


def create_introspection_router(
    registry: FlowRegistry,
    settings: NemusSettings,
) -> APIRouter:
    """Create the optional Process Forest diagnostic & visualization router.

    Endpoints exposed under ``settings.introspection_prefix``:

    - ``GET /flows``: Catalog of all registered business flows.
    - ``GET /forest``: Full Process Forest JSON map + shared waypoints index.
    - ``GET /forest/mermaid``: Mermaid diagram of the complete Process Forest.
    - ``GET /flows/{flow_name}/schema``: Pydantic v2 input JSON Schema.
    - ``GET /flows/{flow_name}/graph``: Per-flow DAG structure as JSON.
    - ``GET /flows/{flow_name}/mermaid``: Per-flow Mermaid ``flowchart TD``.

    Args:
        registry: ``FlowRegistry`` holding all registered flows.
        settings: ``NemusSettings`` controlling prefix and auth dependencies.

    Returns:
        Configured ``APIRouter`` ready to be included in a FastAPI app.
    """
    router = APIRouter(
        prefix=settings.introspection_prefix,
        tags=["Nemus Introspection"],
        dependencies=list(settings.introspection_dependencies),
    )

    @router.get("/flows", summary="List all registered business flows")
    async def list_flows() -> dict[str, Any]:
        return {
            "count": len(registry),
            "flows": [
                {
                    "name": f.name,
                    "description": f.description,
                    "tags": list(f.tags),
                }
                for f in registry.list_flows()
            ],
        }

    @router.get(
        "/forest", summary="Inspect the full Process Forest and shared waypoints"
    )
    async def get_forest() -> dict[str, Any]:
        return registry.to_forest_graph().to_dict()

    @router.get(
        "/forest/mermaid",
        response_class=PlainTextResponse,
        summary="Render the full Process Forest as a Mermaid diagram",
    )
    async def get_forest_mermaid() -> PlainTextResponse:
        return PlainTextResponse(registry.to_forest_mermaid())

    @router.get(
        "/flows/{flow_name}/schema",
        summary="Get the Pydantic JSON Schema for a flow input",
    )
    async def get_flow_schema(flow_name: str) -> dict[str, Any]:
        try:
            flow = registry.get(flow_name)
        except FlowNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return flow.input_json_schema()

    @router.get(
        "/flows/{flow_name}/graph",
        summary="Get the structured DAG JSON for a flow",
    )
    async def get_flow_graph(flow_name: str) -> dict[str, Any]:
        try:
            flow = registry.get(flow_name)
        except FlowNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return flow.to_graph().to_dict()

    @router.get(
        "/flows/{flow_name}/mermaid",
        response_class=PlainTextResponse,
        summary="Render a single flow as a Mermaid diagram",
    )
    async def get_flow_mermaid(flow_name: str) -> PlainTextResponse:
        try:
            flow = registry.get(flow_name)
        except FlowNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return PlainTextResponse(flow.to_mermaid())

    return router


def create_metrics_router(
    renderer: MetricsRenderer,
    settings: NemusSettings,
) -> APIRouter:
    """Create a FastAPI router serving Prometheus exposition metrics.

    Args:
        renderer: Object implementing ``render_latest()`` (e.g. ``PrometheusHooks``).
        settings: ``NemusSettings`` defining ``metrics_path``.

    Returns:
        Configured ``APIRouter`` serving ``GET {settings.metrics_path}``.
    """
    router = APIRouter(tags=["Nemus Metrics"])

    @router.get(
        settings.metrics_path,
        include_in_schema=False,
        summary="Prometheus metrics scrape endpoint",
    )
    async def get_metrics() -> Response:
        payload, content_type = renderer.render_latest()
        return Response(content=payload, media_type=content_type)

    return router


__all__ = [
    "MetricsRenderer",
    "create_introspection_router",
    "create_metrics_router",
    "register_rest_route_for_flow",
]
