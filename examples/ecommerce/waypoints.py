"""Reusable and domain-specific Waypoints and EmissionPoints for E-Commerce."""

from __future__ import annotations

import uuid
from typing import Any

from examples.ecommerce.models import (
    CheckoutRequest,
    CheckoutResponse,
    OrderRecord,
    OrderStatus,
    OrderStatusRequest,
    OrderStatusResponse,
    RefundRequest,
    RefundResponse,
)
from examples.ecommerce.repository import (
    AuditLogCollector,
    FraudScoringService,
    InventoryService,
    NotificationCollector,
    OrderNotFoundError,
    OrderRepository,
    TransientFraudServiceError,
)
from examples.ecommerce.stores import CheckoutStore, LookupStore, RefundStore
from nemus import (
    EmissionPoint,
    ExecutionContext,
    RetryPolicy,
    Waypoint,
    WaypointContractType,
    datapoint_contract,
    waypoint_contract,
)


@waypoint_contract(
    name="validate_order",
    contract_type=WaypointContractType.POLICY,
    description="Compute order total and enforce checkout business invariants.",
)
class ValidateOrderWaypoint(Waypoint[CheckoutRequest, CheckoutRequest, CheckoutStore]):
    async def handle(
        self, input_data: CheckoutRequest, context: ExecutionContext[CheckoutStore]
    ) -> CheckoutRequest:
        total = round(
            sum(item.quantity * item.unit_price for item in input_data.items), 2
        )
        if total <= 0:
            raise ValueError("Order total must be positive")
        context.store.request = input_data
        context.store.total_amount = total
        return input_data


@datapoint_contract(
    name="reserve_inventory",
    contract_type=WaypointContractType.TRANSFORM,
    description="Reserve warehouse stock with automatic Saga rollback on failure.",
)
class ReserveInventoryWaypoint(
    Waypoint[CheckoutRequest, dict[str, int], CheckoutStore]
):
    async def handle(
        self, input_data: CheckoutRequest, context: ExecutionContext[CheckoutStore]
    ) -> dict[str, int]:
        inventory = context.get_resource("inventory", InventoryService)
        reserved = await inventory.reserve(input_data.items)
        context.store.reserved_items = reserved
        return reserved

    async def compensate(
        self,
        input_data: CheckoutRequest,
        output_data: dict[str, int],
        context: ExecutionContext[CheckoutStore],
    ) -> None:
        inventory = context.get_resource("inventory", InventoryService)
        await inventory.release(output_data)


@datapoint_contract(
    name="assess_fraud_risk",
    contract_type=WaypointContractType.POLICY,
    description="Score order fraud risk with automatic retry and timeout protection.",
)
class AssessFraudRiskWaypoint(Waypoint[CheckoutRequest, float, CheckoutStore]):
    retry_policy = RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=0.01,
        backoff_factor=2.0,
        jitter=False,
        retry_on=(TransientFraudServiceError,),
    )
    timeout_seconds = 2.0

    async def handle(
        self, input_data: CheckoutRequest, context: ExecutionContext[CheckoutStore]
    ) -> float:
        fraud_service = context.get_resource("fraud_service", FraudScoringService)
        score = await fraud_service.score(
            context.store.total_amount,
            input_data.shipping_country,
            input_data.customer_email,
        )
        context.store.risk_score = score
        return score


@waypoint_contract(
    name="flag_manual_review",
    contract_type=WaypointContractType.DECISION,
    description="Route high-risk orders to compliance manual review.",
)
class FlagManualReviewWaypoint(
    Waypoint[tuple[dict[str, int], float], OrderRecord, CheckoutStore]
):
    async def handle(
        self,
        input_data: tuple[dict[str, int], float],
        context: ExecutionContext[CheckoutStore],
    ) -> OrderRecord:
        req = context.store.request
        assert req is not None
        return OrderRecord(
            order_id=f"ORD-{uuid.uuid4().hex[:8].upper()}",
            customer_id=req.customer_id,
            customer_email=req.customer_email,
            items=req.items,
            total_amount=context.store.total_amount,
            status=OrderStatus.MANUAL_REVIEW,
            risk_score=input_data[1],
            shipping_tier="HOLD_MANUAL_REVIEW",
        )


@waypoint_contract(
    name="schedule_express_dispatch",
    contract_type=WaypointContractType.TRANSFORM,
    description="Create order scheduled for next-day express courier dispatch.",
)
class ScheduleExpressDispatchWaypoint(
    Waypoint[tuple[dict[str, int], float], OrderRecord, CheckoutStore]
):
    async def handle(
        self,
        input_data: tuple[dict[str, int], float],
        context: ExecutionContext[CheckoutStore],
    ) -> OrderRecord:
        req = context.store.request
        assert req is not None
        return OrderRecord(
            order_id=f"ORD-{uuid.uuid4().hex[:8].upper()}",
            customer_id=req.customer_id,
            customer_email=req.customer_email,
            items=req.items,
            total_amount=context.store.total_amount,
            status=OrderStatus.SCHEDULED_EXPRESS,
            risk_score=input_data[1],
            shipping_tier="EXPRESS_24H",
        )


@waypoint_contract(
    name="schedule_standard_dispatch",
    contract_type=WaypointContractType.TRANSFORM,
    description="Create order scheduled for standard ground shipping.",
)
class ScheduleStandardDispatchWaypoint(
    Waypoint[tuple[dict[str, int], float], OrderRecord, CheckoutStore]
):
    async def handle(
        self,
        input_data: tuple[dict[str, int], float],
        context: ExecutionContext[CheckoutStore],
    ) -> OrderRecord:
        req = context.store.request
        assert req is not None
        return OrderRecord(
            order_id=f"ORD-{uuid.uuid4().hex[:8].upper()}",
            customer_id=req.customer_id,
            customer_email=req.customer_email,
            items=req.items,
            total_amount=context.store.total_amount,
            status=OrderStatus.SCHEDULED_STANDARD,
            risk_score=input_data[1],
            shipping_tier="STANDARD_3_5D",
        )


@datapoint_contract(
    name="persist_order",
    contract_type=WaypointContractType.TRANSFORM,
    description="Persist the newly created order into SQLite and map response.",
)
class PersistOrderWaypoint(Waypoint[OrderRecord, CheckoutResponse, CheckoutStore]):
    async def handle(
        self, input_data: OrderRecord, context: ExecutionContext[CheckoutStore]
    ) -> CheckoutResponse:
        repo: OrderRepository = context.get_resource("order_repo")
        saved = await repo.save(input_data)
        context.store.order_record = saved
        return CheckoutResponse(
            order_id=saved.order_id,
            status=saved.status,
            total_amount=saved.total_amount,
            risk_score=saved.risk_score,
            shipping_tier=saved.shipping_tier,
        )


@datapoint_contract(
    name="load_order",
    contract_type=WaypointContractType.TRANSFORM,
    description="Shared waypoint loading an existing order from SQLite by order_id.",
)
class LoadOrderWaypoint(Waypoint[Any, OrderRecord, Any]):
    async def handle(
        self, input_data: Any, context: ExecutionContext[Any]
    ) -> OrderRecord:
        if (
            isinstance(context.store, RefundStore)
            and isinstance(input_data, RefundRequest)
        ) or (
            isinstance(context.store, LookupStore)
            and isinstance(input_data, OrderStatusRequest)
        ):
            context.store.request = input_data

        repo: OrderRepository = context.get_resource("order_repo")
        order = await repo.get(input_data.order_id)
        if order is None:
            raise OrderNotFoundError(f"Order '{input_data.order_id}' does not exist")
        if isinstance(context.store, RefundStore):
            context.store.loaded_order = order
        return order


@waypoint_contract(
    name="auto_approve_refund",
    contract_type=WaypointContractType.DECISION,
    description="Automatically approve refunds under the instant-approval threshold.",
)
class AutoApproveRefundWaypoint(Waypoint[OrderRecord, OrderRecord, RefundStore]):
    def handle(
        self, input_data: OrderRecord, context: ExecutionContext[RefundStore]
    ) -> OrderRecord:
        req = context.store.request
        assert req is not None
        context.store.requires_manual_review = False
        return input_data.model_copy(
            update={"status": OrderStatus.REFUNDED, "refund_reason": req.reason}
        )


@waypoint_contract(
    name="escalate_refund_review",
    contract_type=WaypointContractType.DECISION,
    description="Escalate high-value refunds to finance operations review.",
)
class EscalateRefundReviewWaypoint(Waypoint[OrderRecord, OrderRecord, RefundStore]):
    def handle(
        self, input_data: OrderRecord, context: ExecutionContext[RefundStore]
    ) -> OrderRecord:
        req = context.store.request
        assert req is not None
        context.store.requires_manual_review = True
        return input_data.model_copy(
            update={
                "status": OrderStatus.REFUND_ESCALATED,
                "refund_reason": req.reason,
            }
        )


@datapoint_contract(
    name="persist_refund_state",
    contract_type=WaypointContractType.TRANSFORM,
    description="Persist updated refund status into SQLite and build RefundResponse.",
)
class PersistRefundStateWaypoint(Waypoint[OrderRecord, RefundResponse, RefundStore]):
    async def handle(
        self, input_data: OrderRecord, context: ExecutionContext[RefundStore]
    ) -> RefundResponse:
        req = context.store.request
        assert req is not None
        repo: OrderRepository = context.get_resource("order_repo")
        saved = await repo.save(input_data)
        return RefundResponse(
            order_id=saved.order_id,
            status=saved.status,
            approved_amount=req.requested_amount,
            requires_manual_review=context.store.requires_manual_review,
        )


@waypoint_contract(
    name="build_order_status_summary",
    contract_type=WaypointContractType.TRANSFORM,
    description="Map persisted order aggregate to an OrderStatusResponse DTO.",
)
class BuildOrderStatusSummaryWaypoint(
    Waypoint[OrderRecord, OrderStatusResponse, LookupStore]
):
    def handle(
        self, input_data: OrderRecord, context: ExecutionContext[LookupStore]
    ) -> OrderStatusResponse:
        include_items = (
            context.store.request.include_items
            if context.store.request is not None
            else True
        )
        return OrderStatusResponse(
            order_id=input_data.order_id,
            customer_id=input_data.customer_id,
            status=input_data.status,
            total_amount=input_data.total_amount,
            shipping_tier=input_data.shipping_tier,
            items=input_data.items if include_items else None,
        )


@waypoint_contract(
    name="audit_emission",
    contract_type=WaypointContractType.CLOSED_OUTPUT,
    description="Shared emission point recording domain events to the audit ledger.",
)
class AuditEmissionPoint(EmissionPoint[Any, Any]):
    async def handle(self, input_data: Any, context: ExecutionContext[Any]) -> None:
        audit_log = context.get_resource("audit_log", AuditLogCollector)
        await audit_log.record(
            event_type=context.flow_name,
            order_id=input_data.order_id,
            status=str(input_data.status),
        )


@waypoint_contract(
    name="notification_emission",
    contract_type=WaypointContractType.OPEN_OUTPUT,
    description="Shared emission point dispatching outbound customer notifications.",
)
class NotificationEmissionPoint(EmissionPoint[Any, Any]):
    async def handle(self, input_data: Any, context: ExecutionContext[Any]) -> None:
        notifier = context.get_resource("notifier", NotificationCollector)
        await notifier.notify(
            channel="email",
            order_id=input_data.order_id,
            message=f"Order {input_data.order_id} is now {input_data.status}",
        )
