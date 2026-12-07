"""Runnable, idiomatic Saga rollback unit tests for all 4 benchmark stacks.

Each function tests the exact same failure scenario:
1. Initial inventory for ``SKU-KEYBOARD`` is ``10``.
2. A checkout request for ``2`` units reserves inventory.
3. Order persistence fails with ``RuntimeError("db down")``.
4. The Saga rollback restores ``SKU-KEYBOARD`` stock back to ``10``.

Used by ``benchmarks/suites/bench_complexity.py`` to measure actual test SLOC
with ``radon`` instead of hardcoded estimates.
"""

from __future__ import annotations

import pytest

from benchmarks.baselines.django_app.app import create_django_asgi_app
from benchmarks.baselines.langgraph_app.app import create_langgraph_app
from benchmarks.baselines.pure_fastapi.app import create_pure_fastapi_app
from examples.ecommerce.flows import build_order_checkout_flow
from examples.ecommerce.models import CheckoutRequest, OrderItem, OrderRecord
from examples.ecommerce.repository import (
    AuditLogCollector,
    FraudScoringService,
    InventoryService,
    NotificationCollector,
)
from nemus import ExecutionContext, waypoint
from nemus.testing import FlowTestHarness


def _sample_checkout_request() -> CheckoutRequest:
    return CheckoutRequest(
        customer_id="cust-saga",
        customer_email="saga@example.com",
        items=[OrderItem(sku="SKU-KEYBOARD", quantity=2, unit_price=99.0)],
        express_shipping=True,
        shipping_country="PL",
    )


async def test_nemus_saga_rollback() -> None:
    """Nemus: override the ``persist_order`` node directly without creating a DB."""
    inventory = InventoryService({"SKU-KEYBOARD": 10})

    @waypoint(name="persist_order")
    async def fail_persist(
        record: OrderRecord, ctx: ExecutionContext[object]
    ) -> OrderRecord:
        raise RuntimeError("db down")

    harness = (
        FlowTestHarness(build_order_checkout_flow())
        .with_resources(
            {
                "inventory": inventory,
                "fraud_service": FraudScoringService(),
                "audit_log": AuditLogCollector(),
                "notifier": NotificationCollector(),
            }
        )
        .override("persist_order", fail_persist)
    )
    run = await harness.run(_sample_checkout_request())

    run.assert_failed()
    run.assert_compensated("reserve_inventory")
    assert inventory.available("SKU-KEYBOARD") == 10


async def test_pure_fastapi_saga_rollback() -> None:
    """Pure FastAPI: instantiate service stack and monkeypatch ``order_repo.save``."""
    _app, container, service = create_pure_fastapi_app(
        db_path=":memory:", initial_stock={"SKU-KEYBOARD": 10}
    )
    await container.order_repo.initialize()

    async def fail_save(_record: OrderRecord) -> OrderRecord:
        raise RuntimeError("db down")

    container.order_repo.save = fail_save  # type: ignore[method-assign]
    try:
        with pytest.raises(RuntimeError, match="db down"):
            await service.checkout(_sample_checkout_request())
        assert container.inventory.available("SKU-KEYBOARD") == 10
    finally:
        await container.order_repo.close()


def test_django_saga_rollback() -> None:
    """Django + Django Ninja: instantiate ASGI service and patch ``order_repo.save``."""
    _app, container, service = create_django_asgi_app(db_path=":memory:")
    container.stock["SKU-KEYBOARD"] = 10

    def fail_save(_record: OrderRecord) -> OrderRecord:
        raise RuntimeError("db down")

    container.order_repo.save = fail_save  # type: ignore[method-assign]
    try:
        with pytest.raises(RuntimeError, match="db down"):
            service.checkout(_sample_checkout_request())
        assert container.stock["SKU-KEYBOARD"] == 10
    finally:
        service.close()


async def test_langgraph_saga_rollback() -> None:
    """LangGraph + FastAPI: instantiate workflow stack and patch ``order_repo.save``."""
    _app, container, workflows = create_langgraph_app(
        db_path=":memory:", initial_stock={"SKU-KEYBOARD": 10}
    )
    await container.order_repo.initialize()

    async def fail_save(_record: OrderRecord) -> OrderRecord:
        raise RuntimeError("db down")

    container.order_repo.save = fail_save  # type: ignore[method-assign]
    try:
        with pytest.raises(RuntimeError, match="db down"):
            await workflows.run_checkout(_sample_checkout_request())
        assert container.inventory.available("SKU-KEYBOARD") == 10
    finally:
        await container.order_repo.close()
