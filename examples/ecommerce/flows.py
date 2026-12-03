"""Process Forest definitions for the E-Commerce reference application."""

from __future__ import annotations

from examples.ecommerce.models import (
    CheckoutRequest,
    CheckoutResponse,
    OrderRecord,
    OrderStatusRequest,
    OrderStatusResponse,
    RefundRequest,
    RefundResponse,
)
from examples.ecommerce.stores import CheckoutStore, LookupStore, RefundStore
from examples.ecommerce.waypoints import (
    AssessFraudRiskWaypoint,
    AuditEmissionPoint,
    AutoApproveRefundWaypoint,
    BuildOrderStatusSummaryWaypoint,
    EscalateRefundReviewWaypoint,
    FlagManualReviewWaypoint,
    LoadOrderWaypoint,
    NotificationEmissionPoint,
    PersistOrderWaypoint,
    PersistRefundStateWaypoint,
    ReserveInventoryWaypoint,
    ScheduleExpressDispatchWaypoint,
    ScheduleStandardDispatchWaypoint,
    ValidateOrderWaypoint,
)
from nemus import ExecutionContext, Flow, Way


def _is_high_risk(
    parallel_output: tuple[dict[str, int], float],
) -> bool:
    return parallel_output[1] >= 0.7


def _is_express_shipping(
    parallel_output: tuple[dict[str, int], float],
    context: ExecutionContext[CheckoutStore],
) -> bool:
    return context.store.request is not None and context.store.request.express_shipping


def _eligible_for_auto_refund(
    order: OrderRecord,
    context: ExecutionContext[RefundStore],
) -> bool:
    req = context.store.request
    if req is None:
        return False
    return req.requested_amount <= 500.0 and req.requested_amount <= order.total_amount


def build_order_checkout_flow() -> Flow[
    CheckoutRequest, CheckoutResponse, CheckoutStore
]:
    """Assemble the ``order_checkout`` business process graph."""
    shipping_decision = Way.when(
        _is_express_shipping,
        ScheduleExpressDispatchWaypoint(),
        ScheduleStandardDispatchWaypoint(),
        name="is_express_shipping",
    )
    risk_decision = Way.when(
        _is_high_risk,
        FlagManualReviewWaypoint(),
        shipping_decision,
        name="is_high_risk",
    )
    return (
        Flow.builder(
            name="order_checkout",
            description=(
                "Validate order, reserve inventory and assess fraud risk in parallel, "
                "route fulfillment tier, persist order, and emit audit/notifications."
            ),
            input_model=CheckoutRequest,
            output_model=CheckoutResponse,
            tags=("Orders",),
        )
        .start(ValidateOrderWaypoint(), CheckoutStore)
        .parallel(
            ReserveInventoryWaypoint(),
            AssessFraudRiskWaypoint(),
            name="inventory_and_fraud",
        )
        .then(risk_decision)
        .then(PersistOrderWaypoint())
        .emit(AuditEmissionPoint())
        .emit(NotificationEmissionPoint())
        .build()
    )


def build_order_refund_flow() -> Flow[RefundRequest, RefundResponse, RefundStore]:
    """Assemble the ``order_refund`` business process graph."""
    return (
        Flow.builder(
            name="order_refund",
            description=(
                "Load existing order, auto-approve or escalate refund request, "
                "persist refund state, and emit audit/notifications."
            ),
            input_model=RefundRequest,
            output_model=RefundResponse,
            tags=("Orders",),
        )
        .start(LoadOrderWaypoint(), RefundStore)
        .when(
            _eligible_for_auto_refund,
            AutoApproveRefundWaypoint(),
            EscalateRefundReviewWaypoint(),
            name="eligible_for_auto_refund",
        )
        .then(PersistRefundStateWaypoint())
        .emit(AuditEmissionPoint())
        .emit(NotificationEmissionPoint())
        .build()
    )


def build_order_status_flow() -> Flow[
    OrderStatusRequest, OrderStatusResponse, LookupStore
]:
    """Assemble the ``order_status`` read-only process graph."""
    return (
        Flow.builder(
            name="order_status",
            description="Load an existing order and build a status summary response.",
            input_model=OrderStatusRequest,
            output_model=OrderStatusResponse,
            tags=("Orders",),
        )
        .start(LoadOrderWaypoint(), LookupStore)
        .then(BuildOrderStatusSummaryWaypoint())
        .build()
    )
