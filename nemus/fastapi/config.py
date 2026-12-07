"""Configuration models for integrating Nemus with FastAPI."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

HttpMethod = Literal["GET", "POST", "PUT", "PATCH", "DELETE"]


@dataclass(frozen=True, slots=True)
class RestRoute:
    """Declarative HTTP route binding a ``Flow`` to a classic FastAPI endpoint.

    Business routes are registered at the exact ``path`` specified — Nemus
    never injects any framework prefix onto business REST paths.

    Attributes:
        method: HTTP verb (``GET``, ``POST``, ``PUT``, ``PATCH``, ``DELETE``).
        path: Exact FastAPI route path (e.g. ``"/api/v1/orders/checkout"`` or
            ``"/api/v1/orders/{order_id}"``).
        status_code: HTTP status code returned on success (default ``200``).
        summary: Optional OpenAPI operation summary (defaults to flow description).
        tags: Optional OpenAPI tags (falls back to ``flow.tags``).
        dependencies: Optional FastAPI ``Depends(...)`` list applied to this route.
        resources_dependency: Optional FastAPI dependency callable returning a
            ``dict[str, Any]`` injected per-request into ``ExecutionContext.resources``.
    """

    method: HttpMethod
    path: str
    status_code: int = 200
    summary: str | None = None
    tags: tuple[str, ...] = ()
    dependencies: tuple[Any, ...] = ()
    resources_dependency: Callable[..., Any] | None = None


class NemusSettings(BaseModel):
    """Runtime settings governing ``Nemus`` / ``NemusExtension`` inside FastAPI.

    Attributes:
        wait_for_side_effects: Whether ``emit`` side effects are awaited before
            returning the HTTP response (default ``True``).
        capture_trace: Whether to capture ``ExecutionTrace`` per request.
        timeout_seconds: Optional global timeout applied to every flow request.
        run_compensations: Whether to run LIFO Saga rollbacks on failure.
        expose_introspection: Whether to mount diagnostic process-forest routes
            under ``introspection_prefix`` (default ``False`` — opt in explicitly
            for local development or protect with ``introspection_dependencies``).
        introspection_prefix: URL prefix for diagnostic routes (default ``"/_nemus"``).
        introspection_dependencies: FastAPI ``Depends(...)`` guards protecting
            diagnostic introspection endpoints in production.
        expose_error_details: Whether HTTP ``500`` / ``504`` JSON responses
            include internal exception messages, node names, and compensation
            error strings (default ``False`` to prevent leaking internals).
        expose_metrics: Whether to expose Prometheus metrics at ``metrics_path``
            when a metrics renderer hook is configured.
        metrics_path: URL path for Prometheus scraping (default ``"/metrics"``).
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    wait_for_side_effects: bool = True
    capture_trace: bool = True
    timeout_seconds: float | None = Field(default=None, gt=0)
    run_compensations: bool = True
    expose_introspection: bool = False
    introspection_prefix: str = "/_nemus"
    introspection_dependencies: tuple[Any, ...] = ()
    expose_error_details: bool = False
    expose_metrics: bool = False
    metrics_path: str = "/metrics"


__all__ = [
    "HttpMethod",
    "NemusSettings",
    "RestRoute",
]
