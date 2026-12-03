"""End-to-end tests for the E-Commerce Process Forest sample application."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from prometheus_client import CollectorRegistry

from examples.ecommerce.app import create_ecommerce_app
from examples.ecommerce.flows import build_order_checkout_flow
from examples.ecommerce.models import CheckoutRequest, OrderItem, OrderStatus
from examples.ecommerce.repository import (
    AuditLogCollector,
    FraudScoringService,
    InventoryService,
    NotificationCollector,
    SQLiteOrderRepository,
)
from nemus import FlowExecutionError
from nemus.testing import FlowTestHarness


def test_ecommerce_full_lifecycle_checkout_status_refund_and_metrics() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    prom_registry = CollectorRegistry()

    app, container = create_ecommerce_app(
        db_path=":memory:",
        fraud_fail_first_n=1,  # First call transiently fails -> RetryPolicy recovers!
        prometheus_registry=prom_registry,
        otel_tracer=provider.get_tracer("ecommerce.test"),
    )

    with TestClient(app) as client:
        # 1. Standard checkout (triggers 1 transient fraud retry and succeeds)
        std_resp = client.post(
            "/api/v1/orders/checkout",
            json={
                "customer_id": "cust-1",
                "customer_email": "alice@example.com",
                "items": [{"sku": "SKU-KEYBOARD", "quantity": 2, "unit_price": 100.0}],
                "express_shipping": False,
                "shipping_country": "PL",
            },
        )
        assert std_resp.status_code == 201
        std_data = std_resp.json()
        assert std_data["status"] == OrderStatus.SCHEDULED_STANDARD.value
        assert std_data["total_amount"] == 200.0
        assert container.inventory.available("SKU-KEYBOARD") == 98
        assert container.fraud_service.call_count == 2  # 1 failure + 1 retry success

        # 2. Express checkout
        exp_resp = client.post(
            "/api/v1/orders/checkout",
            json={
                "customer_id": "cust-2",
                "customer_email": "bob@example.com",
                "items": [{"sku": "SKU-MONITOR", "quantity": 1, "unit_price": 400.0}],
                "express_shipping": True,
                "shipping_country": "DE",
            },
        )
        assert exp_resp.status_code == 201
        assert exp_resp.json()["status"] == OrderStatus.SCHEDULED_EXPRESS.value

        # 3. High-risk checkout -> MANUAL_REVIEW branch
        risk_resp = client.post(
            "/api/v1/orders/checkout",
            json={
                "customer_id": "cust-3",
                "customer_email": "fraud@domain.suspicious",
                "items": [{"sku": "SKU-LAPTOP", "quantity": 3, "unit_price": 2000.0}],
                "express_shipping": True,
                "shipping_country": "PL",
            },
        )
        assert risk_resp.status_code == 201
        risk_data = risk_resp.json()
        assert risk_data["status"] == OrderStatus.MANUAL_REVIEW.value

        # 4. Status lookup via shared LoadOrderWaypoint
        order_id = std_data["order_id"]
        status_resp = client.get(f"/api/v1/orders/{order_id}?include_items=true")
        assert status_resp.status_code == 200
        assert status_resp.json()["order_id"] == order_id
        assert len(status_resp.json()["items"]) == 1

        # 5. Auto-approved refund (amount <= 500)
        refund_resp = client.post(
            "/api/v1/orders/refund",
            json={
                "order_id": order_id,
                "reason": "Wrong color",
                "requested_amount": 150.0,
            },
        )
        assert refund_resp.status_code == 200
        assert refund_resp.json()["status"] == OrderStatus.REFUNDED.value
        assert refund_resp.json()["requires_manual_review"] is False

        # 6. Escalated refund (amount > 500)
        esc_resp = client.post(
            "/api/v1/orders/refund",
            json={
                "order_id": risk_data["order_id"],
                "reason": "High-value return",
                "requested_amount": 1500.0,
            },
        )
        assert esc_resp.status_code == 200
        assert esc_resp.json()["status"] == OrderStatus.REFUND_ESCALATED.value
        assert esc_resp.json()["requires_manual_review"] is True

        # 7. Shared EmissionPoints fired for all 3 checkouts + 2 refunds = 5
        assert len(container.audit_log.entries) == 5
        assert len(container.notifier.sent) == 5

        # 8. Process Forest introspection reports shared waypoints across the 3 flows
        forest = client.get("/_nemus/forest").json()
        assert forest["flow_count"] == 3
        assert set(forest["shared_waypoints"].keys()) == {
            "audit_emission",
            "load_order",
            "notification_emission",
        }
        forest_mermaid = client.get("/_nemus/forest/mermaid").text
        assert "Shared Waypoints" in forest_mermaid

        # 9. Prometheus metrics and OpenTelemetry spans recorded
        metrics_text = client.get("/metrics").text
        assert (
            'nemus_flow_executions_total{flow="order_checkout",status="ok"} 3.0'
            in metrics_text
        )
        retry_metric = (
            'nemus_node_retries_total{flow="order_checkout",'
            'node="assess_fraud_risk"} 1.0'
        )
        assert retry_metric in metrics_text
        span_names = {s.name for s in exporter.get_finished_spans()}
        assert "nemus.flow.order_checkout" in span_names
        assert "nemus.flow.order_refund" in span_names
        assert "nemus.flow.order_status" in span_names


@pytest.mark.asyncio
async def test_ecommerce_saga_compensates_inventory_when_persistence_fails() -> None:
    """When persist_order fails, ReserveInventoryWaypoint.compensate restores stock."""
    inventory = InventoryService({"SKU-LAPTOP": 10})
    repo = SQLiteOrderRepository(":memory:")
    await repo.initialize()

    async def failing_persist(_order: object, _ctx: object) -> object:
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

    run = await harness.run(
        CheckoutRequest(
            customer_id="cust-saga",
            customer_email="saga@example.com",
            items=[OrderItem(sku="SKU-LAPTOP", quantity=4, unit_price=1000.0)],
            express_shipping=False,
        )
    )
    await repo.close()

    run.assert_failed(FlowExecutionError)
    run.assert_compensated("reserve_inventory")
    # Inventory MUST be fully restored from 6 back to 10!
    assert inventory.available("SKU-LAPTOP") == 10
