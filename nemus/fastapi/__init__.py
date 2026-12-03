"""FastAPI integration for Nemus Process Forests (extra: ``nemus[fastapi]``)."""

from nemus.fastapi.app import Nemus, NemusExtension
from nemus.fastapi.config import HttpMethod, NemusSettings, RestRoute
from nemus.fastapi.router import (
    MetricsRenderer,
    create_introspection_router,
    create_metrics_router,
    register_rest_route_for_flow,
)

__all__ = [
    "HttpMethod",
    "MetricsRenderer",
    "Nemus",
    "NemusExtension",
    "NemusSettings",
    "RestRoute",
    "create_introspection_router",
    "create_metrics_router",
    "register_rest_route_for_flow",
]
