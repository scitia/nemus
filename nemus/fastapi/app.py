"""Hybrid FastAPI integration: ``NemusExtension`` and ``Nemus(FastAPI)``."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import JSONResponse

from nemus.fastapi.config import NemusSettings, RestRoute
from nemus.fastapi.router import (
    MetricsRenderer,
    create_introspection_router,
    create_metrics_router,
    register_rest_route_for_flow,
)
from nemus.flows.builder import Flow, FlowRegistry
from nemus.flows.engine import FlowEngine
from nemus.flows.execution import (
    CompensationError,
    ExecutionOptions,
    FlowExecutionError,
    FlowNotFoundError,
    FlowTimeoutError,
    FlowValidationError,
)
from nemus.flows.hooks import ExecutionHooks


def _register_exception_handlers(app: FastAPI, settings: NemusSettings) -> None:
    """Install structured JSON exception handlers for Nemus domain errors."""

    @app.exception_handler(FlowValidationError)
    async def _handle_validation(
        request: Request, exc: FlowValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={
                "error": "flow_validation_error",
                "message": str(exc),
                "details": exc.errors,
            },
        )

    @app.exception_handler(FlowNotFoundError)
    async def _handle_not_found(
        request: Request, exc: FlowNotFoundError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={
                "error": "flow_not_found",
                "message": str(exc),
            },
        )

    @app.exception_handler(FlowTimeoutError)
    async def _handle_timeout(request: Request, exc: FlowTimeoutError) -> JSONResponse:
        if settings.expose_error_details:
            content: dict[str, Any] = {
                "error": "flow_timeout",
                "message": str(exc),
                "timeout_seconds": exc.timeout_seconds,
                "node": exc.node_name,
            }
        else:
            content = {
                "error": "flow_timeout",
                "message": "Flow execution timed out",
            }
        return JSONResponse(status_code=504, content=content)

    @app.exception_handler(CompensationError)
    async def _handle_compensation(
        request: Request, exc: CompensationError
    ) -> JSONResponse:
        if settings.expose_error_details:
            content: dict[str, Any] = {
                "error": "compensation_error",
                "message": str(exc),
                "node": exc.node_name,
                "compensation_errors": {
                    k: str(v) for k, v in exc.compensation_errors.items()
                },
            }
        else:
            content = {
                "error": "compensation_error",
                "message": "Internal flow execution error",
            }
        return JSONResponse(status_code=500, content=content)

    @app.exception_handler(FlowExecutionError)
    async def _handle_execution(
        request: Request, exc: FlowExecutionError
    ) -> JSONResponse:
        if settings.expose_error_details:
            content: dict[str, Any] = {
                "error": "flow_execution_error",
                "message": str(exc),
                "node": exc.node_name,
            }
        else:
            content = {
                "error": "flow_execution_error",
                "message": "Internal flow execution error",
            }
        return JSONResponse(status_code=500, content=content)


def _wrap_lifespan_for_shutdown(app: FastAPI, engine: FlowEngine) -> None:
    """Wrap ``app.router.lifespan_context`` so ``engine.aclose()`` runs on shutdown."""
    previous_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def _nemus_lifespan(target_app: FastAPI) -> AsyncIterator[Any]:
        async with previous_lifespan(target_app) as state:
            try:
                yield state
            finally:
                await engine.aclose()

    app.router.lifespan_context = _nemus_lifespan


class NemusExtension:
    """Composable extension attaching a Nemus Process Forest to any ``FastAPI`` app.

    Register flows via ``register_flow(...)`` or ``@nemus.flow(...)``, then call
    ``init_app(app)`` (or pass ``app`` to ``__init__``).

    Attributes:
        settings: Active ``NemusSettings``.
        registry: ``FlowRegistry`` storing all registered flows.
        engine: Shared ``FlowEngine`` executing registered flows.
    """

    def __init__(
        self,
        app: FastAPI | None = None,
        *,
        settings: NemusSettings | None = None,
        registry: FlowRegistry | None = None,
        engine: FlowEngine | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metrics_renderer: MetricsRenderer | None = None,
    ) -> None:
        self.settings = settings or NemusSettings()
        self.registry = registry or FlowRegistry()
        self.engine = engine or FlowEngine(
            options=ExecutionOptions(
                wait_for_side_effects=self.settings.wait_for_side_effects,
                capture_trace=self.settings.capture_trace,
                timeout_seconds=self.settings.timeout_seconds,
                run_compensations=self.settings.run_compensations,
            ),
            hooks=hooks,
        )
        self._metrics_renderer = metrics_renderer or self._detect_metrics_renderer(
            self.engine.hooks
        )
        self._pending_routes: list[tuple[Flow[Any, Any, Any], RestRoute]] = []
        self._app: FastAPI | None = None
        if app is not None:
            self.init_app(app)

    @staticmethod
    def _detect_metrics_renderer(
        hooks: Sequence[ExecutionHooks],
    ) -> MetricsRenderer | None:
        for hook in hooks:
            if isinstance(hook, MetricsRenderer):
                return hook
        return None

    def register_flow(
        self,
        flow: Flow[Any, Any, Any],
        *,
        rest_route: RestRoute | None = None,
    ) -> Flow[Any, Any, Any]:
        """Register a ``Flow`` in the forest and optionally bind a REST endpoint.

        Args:
            flow: Validated ``Flow`` definition.
            rest_route: Optional ``RestRoute`` exposing this flow as a classic
                FastAPI REST endpoint with full OpenAPI schemas.

        Returns:
            The registered ``Flow`` instance.
        """
        self.registry.register(flow)
        if rest_route is not None:
            if self._app is not None:
                route_router = APIRouter()
                register_rest_route_for_flow(
                    route_router, flow, self.engine, rest_route
                )
                self._app.include_router(route_router)
            else:
                self._pending_routes.append((flow, rest_route))
        return flow

    def flow(
        self,
        *,
        rest_route: RestRoute | None = None,
    ) -> Callable[[Callable[[], Flow[Any, Any, Any]]], Flow[Any, Any, Any]]:
        """Decorate a zero-argument flow factory function to build and register it.

        Args:
            rest_route: Optional ``RestRoute`` exposing the built flow over HTTP.

        Returns:
            Decorator returning the registered ``Flow`` object.
        """

        def decorator(
            factory: Callable[[], Flow[Any, Any, Any]],
        ) -> Flow[Any, Any, Any]:
            built = factory()
            return self.register_flow(built, rest_route=rest_route)

        return decorator

    def init_app(self, app: FastAPI) -> None:
        """Mount all routes, exception handlers, introspection, and lifespan on ``app``.

        Args:
            app: Target ``FastAPI`` application instance.
        """
        if self._app is app:
            return
        self._app = app

        _register_exception_handlers(app, self.settings)
        _wrap_lifespan_for_shutdown(app, self.engine)

        if self._pending_routes:
            business_router = APIRouter()
            for flow, rest_route in self._pending_routes:
                register_rest_route_for_flow(
                    business_router, flow, self.engine, rest_route
                )
            app.include_router(business_router)
            self._pending_routes.clear()

        if self.settings.expose_introspection:
            app.include_router(
                create_introspection_router(self.registry, self.settings)
            )

        if self.settings.expose_metrics and self._metrics_renderer is not None:
            app.include_router(
                create_metrics_router(self._metrics_renderer, self.settings)
            )


class Nemus(FastAPI):
    """Drop-in ``FastAPI`` subclass powered by a Nemus Business Process Forest.

    Combines full standard ``FastAPI`` functionality with ``register_flow()``,
    ``@app.flow()``, Process Forest introspection, Prometheus metrics mounting,
    and graceful background side-effect draining on shutdown.

    Args:
        *args: Positional arguments forwarded to ``FastAPI.__init__``.
        nemus_settings: Optional ``NemusSettings`` controlling engine and
            diagnostic routers.
        registry: Optional pre-populated ``FlowRegistry``.
        engine: Optional pre-configured ``FlowEngine``.
        hooks: Sequence of ``ExecutionHooks`` (e.g. ``OpenTelemetryHooks``,
            ``PrometheusHooks``, ``StructuredLoggingHooks``).
        metrics_renderer: Optional explicit metrics renderer for ``/metrics``.
        **kwargs: Keyword arguments forwarded to ``FastAPI.__init__``.
    """

    def __init__(
        self,
        *args: Any,
        nemus_settings: NemusSettings | None = None,
        registry: FlowRegistry | None = None,
        engine: FlowEngine | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metrics_renderer: MetricsRenderer | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.nemus = NemusExtension(
            self,
            settings=nemus_settings,
            registry=registry,
            engine=engine,
            hooks=hooks,
            metrics_renderer=metrics_renderer,
        )

    @property
    def flow_registry(self) -> FlowRegistry:
        """Return the ``FlowRegistry`` (Process Forest) attached to this app."""
        return self.nemus.registry

    @property
    def flow_engine(self) -> FlowEngine:
        """Return the ``FlowEngine`` executing flows for this app."""
        return self.nemus.engine

    def register_flow(
        self,
        flow: Flow[Any, Any, Any],
        *,
        rest_route: RestRoute | None = None,
    ) -> Flow[Any, Any, Any]:
        """Register a ``Flow`` and optionally bind a Classic REST endpoint.

        Args:
            flow: Validated ``Flow`` definition.
            rest_route: Optional ``RestRoute`` exposing the flow via OpenAPI REST.

        Returns:
            The registered ``Flow``.
        """
        return self.nemus.register_flow(flow, rest_route=rest_route)

    def flow(
        self,
        *,
        rest_route: RestRoute | None = None,
    ) -> Callable[[Callable[[], Flow[Any, Any, Any]]], Flow[Any, Any, Any]]:
        """Decorate a zero-argument factory returning a ``Flow`` to register it."""
        return self.nemus.flow(rest_route=rest_route)


__all__ = [
    "Nemus",
    "NemusExtension",
]
