"""Runnable FastAPI + Nemus E-Commerce application."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI
from opentelemetry.trace import Tracer
from prometheus_client import CollectorRegistry

from examples.ecommerce.flows import (
    build_order_checkout_flow,
    build_order_refund_flow,
    build_order_status_flow,
)
from examples.ecommerce.repository import (
    AuditLogCollector,
    FraudScoringService,
    InventoryService,
    NotificationCollector,
    SQLiteOrderRepository,
)
from nemus.fastapi import Nemus, NemusSettings, RestRoute
from nemus.observability import StructuredLoggingHooks
from nemus.observability.metrics import PrometheusHooks
from nemus.observability.tracing import OpenTelemetryHooks


@dataclass
class EcommerceContainer:
    """Application services shared across requests and injected per-request."""

    order_repo: SQLiteOrderRepository
    inventory: InventoryService
    fraud_service: FraudScoringService
    audit_log: AuditLogCollector
    notifier: NotificationCollector
    prometheus_hooks: PrometheusHooks

    def as_resources(self) -> dict[str, Any]:
        return {
            "order_repo": self.order_repo,
            "inventory": self.inventory,
            "fraud_service": self.fraud_service,
            "audit_log": self.audit_log,
            "notifier": self.notifier,
        }


def create_ecommerce_app(
    *,
    db_path: str = ":memory:",
    initial_stock: dict[str, int] | None = None,
    fraud_fail_first_n: int = 0,
    prometheus_registry: CollectorRegistry | None = None,
    otel_tracer: Tracer | None = None,
    wait_for_side_effects: bool = True,
) -> tuple[Nemus, EcommerceContainer]:
    """Create a fully wired Nemus E-Commerce FastAPI app and its service container."""
    order_repo = SQLiteOrderRepository(db_path=db_path)
    inventory = InventoryService(initial_stock=initial_stock)
    fraud_service = FraudScoringService(fail_first_n_calls=fraud_fail_first_n)
    audit_log = AuditLogCollector()
    notifier = NotificationCollector()
    prom_hooks = PrometheusHooks(
        registry=prometheus_registry or CollectorRegistry(),
        namespace="nemus",
    )
    otel_hooks = OpenTelemetryHooks(tracer=otel_tracer)
    log_hooks = StructuredLoggingHooks()

    container = EcommerceContainer(
        order_repo=order_repo,
        inventory=inventory,
        fraud_service=fraud_service,
        audit_log=audit_log,
        notifier=notifier,
        prometheus_hooks=prom_hooks,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await order_repo.initialize()
        try:
            yield
        finally:
            await order_repo.close()

    async def get_resources() -> dict[str, Any]:
        return container.as_resources()

    app = Nemus(
        title="Nemus E-Commerce Reference Service",
        version="0.1.0",
        lifespan=lifespan,
        nemus_settings=NemusSettings(
            wait_for_side_effects=wait_for_side_effects,
            expose_introspection=True,
            expose_metrics=True,
        ),
        hooks=(log_hooks, otel_hooks, prom_hooks),
    )

    app.register_flow(
        build_order_checkout_flow(),
        rest_route=RestRoute(
            method="POST",
            path="/api/v1/orders/checkout",
            status_code=201,
            resources_dependency=get_resources,
        ),
    )
    app.register_flow(
        build_order_refund_flow(),
        rest_route=RestRoute(
            method="POST",
            path="/api/v1/orders/refund",
            status_code=200,
            resources_dependency=get_resources,
        ),
    )
    app.register_flow(
        build_order_status_flow(),
        rest_route=RestRoute(
            method="GET",
            path="/api/v1/orders/{order_id}",
            status_code=200,
            resources_dependency=get_resources,
        ),
    )

    return app, container


app, container = create_ecommerce_app(db_path="ecommerce.db")
