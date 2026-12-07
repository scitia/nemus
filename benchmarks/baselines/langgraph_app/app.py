"""Idiomatic LangGraph StateGraph baseline implementing the E-Commerce flows.

Models the same 3 business processes using LangGraph ``StateGraph`` (fan-out /
fan-in parallel branches, conditional edges, tenacity retry, manual Saga rollback
tracked inside ``TypedDict`` state, and FastAPI HTTP exposure).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal, TypedDict

from fastapi import FastAPI, HTTPException
from langgraph.graph import END, START, StateGraph
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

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
    SQLiteOrderRepository,
    TransientFraudServiceError,
)


class CheckoutGraphState(TypedDict, total=False):
    request: CheckoutRequest
    total_amount: float
    reserved_items: dict[str, int]
    risk_score: float
    order_record: OrderRecord
    response: CheckoutResponse


class RefundGraphState(TypedDict, total=False):
    request: RefundRequest
    order_record: OrderRecord
    requires_manual_review: bool
    response: RefundResponse


class StatusGraphState(TypedDict, total=False):
    request: OrderStatusRequest
    order_record: OrderRecord
    response: OrderStatusResponse


@dataclass
class LangGraphContainer:
    """Shared domain services for the LangGraph baseline."""

    order_repo: SQLiteOrderRepository
    inventory: InventoryService
    fraud_service: FraudScoringService
    audit_log: AuditLogCollector
    notifier: NotificationCollector


class LangGraphOrderWorkflows:
    """Compiled LangGraph StateGraph suite for E-Commerce checkout, refund, status."""

    def __init__(self, container: LangGraphContainer) -> None:
        self._c = container
        self.checkout_graph = self._build_checkout_graph()
        self.refund_graph = self._build_refund_graph()
        self.status_graph = self._build_status_graph()

    def _build_checkout_graph(self) -> Any:
        c = self._c

        async def validate_order(state: CheckoutGraphState) -> dict[str, Any]:
            req = state["request"]
            total = round(sum(i.quantity * i.unit_price for i in req.items), 2)
            if total <= 0:
                raise ValueError("Order total must be positive")
            return {"total_amount": total}

        async def reserve_inventory(state: CheckoutGraphState) -> dict[str, Any]:
            reserved = await c.inventory.reserve(state["request"].items)
            return {"reserved_items": reserved}

        async def assess_fraud(state: CheckoutGraphState) -> dict[str, Any]:
            req = state["request"]
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(3),
                wait=wait_exponential(multiplier=0.01, min=0.01, max=5.0),
                retry=retry_if_exception_type(TransientFraudServiceError),
                reraise=True,
            ):
                with attempt:
                    score = await asyncio.wait_for(
                        c.fraud_service.score(
                            state["total_amount"],
                            req.shipping_country,
                            req.customer_email,
                        ),
                        timeout=2.0,
                    )
                    return {"risk_score": score}
            raise RuntimeError("unreachable")  # pragma: no cover

        async def join_checks(state: CheckoutGraphState) -> dict[str, Any]:
            return {}

        def route_fulfillment(
            state: CheckoutGraphState,
        ) -> Literal["manual_review", "express", "standard"]:
            if state["risk_score"] >= 0.7:
                return "manual_review"
            if state["request"].express_shipping:
                return "express"
            return "standard"

        def _make_record(
            state: CheckoutGraphState, status: OrderStatus, tier: str
        ) -> dict[str, Any]:
            req = state["request"]
            return {
                "order_record": OrderRecord(
                    order_id=f"ORD-{uuid.uuid4().hex[:8].upper()}",
                    customer_id=req.customer_id,
                    customer_email=req.customer_email,
                    items=req.items,
                    total_amount=state["total_amount"],
                    status=status,
                    risk_score=state["risk_score"],
                    shipping_tier=tier,
                )
            }

        async def flag_manual_review(state: CheckoutGraphState) -> dict[str, Any]:
            return _make_record(state, OrderStatus.MANUAL_REVIEW, "HOLD_MANUAL_REVIEW")

        async def schedule_express(state: CheckoutGraphState) -> dict[str, Any]:
            return _make_record(state, OrderStatus.SCHEDULED_EXPRESS, "EXPRESS_24H")

        async def schedule_standard(state: CheckoutGraphState) -> dict[str, Any]:
            return _make_record(state, OrderStatus.SCHEDULED_STANDARD, "STANDARD_3_5D")

        async def persist_and_emit(state: CheckoutGraphState) -> dict[str, Any]:
            try:
                saved = await c.order_repo.save(state["order_record"])
            except Exception:
                reserved = state.get("reserved_items")
                if reserved:
                    await c.inventory.release(reserved)
                raise
            resp = CheckoutResponse(
                order_id=saved.order_id,
                status=saved.status,
                total_amount=saved.total_amount,
                risk_score=saved.risk_score,
                shipping_tier=saved.shipping_tier,
            )
            await c.audit_log.record("order_checkout", resp.order_id, str(resp.status))
            await c.notifier.notify(
                "email", resp.order_id, f"Order {resp.order_id} is now {resp.status}"
            )
            return {"response": resp}

        builder: StateGraph[CheckoutGraphState] = StateGraph(CheckoutGraphState)
        builder.add_node("validate_order", validate_order)
        builder.add_node("reserve_inventory", reserve_inventory)
        builder.add_node("assess_fraud", assess_fraud)
        builder.add_node("join_checks", join_checks)
        builder.add_node("manual_review", flag_manual_review)
        builder.add_node("express", schedule_express)
        builder.add_node("standard", schedule_standard)
        builder.add_node("persist_and_emit", persist_and_emit)

        builder.add_edge(START, "validate_order")
        builder.add_edge("validate_order", "reserve_inventory")
        builder.add_edge("validate_order", "assess_fraud")
        builder.add_edge("reserve_inventory", "join_checks")
        builder.add_edge("assess_fraud", "join_checks")
        builder.add_conditional_edges(
            "join_checks",
            route_fulfillment,
            {
                "manual_review": "manual_review",
                "express": "express",
                "standard": "standard",
            },
        )
        builder.add_edge("manual_review", "persist_and_emit")
        builder.add_edge("express", "persist_and_emit")
        builder.add_edge("standard", "persist_and_emit")
        builder.add_edge("persist_and_emit", END)
        return builder.compile()

    def _build_refund_graph(self) -> Any:
        c = self._c

        async def load_order(state: RefundGraphState) -> dict[str, Any]:
            order = await c.order_repo.get(state["request"].order_id)
            if order is None:
                raise HTTPException(status_code=404, detail="Order not found")
            return {"order_record": order}

        def route_refund(state: RefundGraphState) -> Literal["auto", "escalate"]:
            req = state["request"]
            order = state["order_record"]
            if req.requested_amount <= 500.0 and req.requested_amount <= order.total_amount:
                return "auto"
            return "escalate"

        async def auto_approve(state: RefundGraphState) -> dict[str, Any]:
            return {
                "order_record": state["order_record"].model_copy(
                    update={
                        "status": OrderStatus.REFUNDED,
                        "refund_reason": state["request"].reason,
                    }
                ),
                "requires_manual_review": False,
            }

        async def escalate(state: RefundGraphState) -> dict[str, Any]:
            return {
                "order_record": state["order_record"].model_copy(
                    update={
                        "status": OrderStatus.REFUND_ESCALATED,
                        "refund_reason": state["request"].reason,
                    }
                ),
                "requires_manual_review": True,
            }

        async def persist_and_emit(state: RefundGraphState) -> dict[str, Any]:
            saved = await c.order_repo.save(state["order_record"])
            resp = RefundResponse(
                order_id=saved.order_id,
                status=saved.status,
                approved_amount=state["request"].requested_amount,
                requires_manual_review=state["requires_manual_review"],
            )
            await c.audit_log.record("order_refund", resp.order_id, str(resp.status))
            await c.notifier.notify(
                "email", resp.order_id, f"Order {resp.order_id} is now {resp.status}"
            )
            return {"response": resp}

        builder: StateGraph[RefundGraphState] = StateGraph(RefundGraphState)
        builder.add_node("load_order", load_order)
        builder.add_node("auto", auto_approve)
        builder.add_node("escalate", escalate)
        builder.add_node("persist_and_emit", persist_and_emit)
        builder.add_edge(START, "load_order")
        builder.add_conditional_edges(
            "load_order", route_refund, {"auto": "auto", "escalate": "escalate"}
        )
        builder.add_edge("auto", "persist_and_emit")
        builder.add_edge("escalate", "persist_and_emit")
        builder.add_edge("persist_and_emit", END)
        return builder.compile()

    def _build_status_graph(self) -> Any:
        c = self._c

        async def load_order(state: StatusGraphState) -> dict[str, Any]:
            order = await c.order_repo.get(state["request"].order_id)
            if order is None:
                raise HTTPException(status_code=404, detail="Order not found")
            return {"order_record": order}

        async def build_summary(state: StatusGraphState) -> dict[str, Any]:
            order = state["order_record"]
            return {
                "response": OrderStatusResponse(
                    order_id=order.order_id,
                    customer_id=order.customer_id,
                    status=order.status,
                    total_amount=order.total_amount,
                    shipping_tier=order.shipping_tier,
                    items=order.items if state["request"].include_items else None,
                )
            }

        builder: StateGraph[StatusGraphState] = StateGraph(StatusGraphState)
        builder.add_node("load_order", load_order)
        builder.add_node("build_summary", build_summary)
        builder.add_edge(START, "load_order")
        builder.add_edge("load_order", "build_summary")
        builder.add_edge("build_summary", END)
        return builder.compile()

    async def run_checkout(self, req: CheckoutRequest) -> CheckoutResponse:
        out = await self.checkout_graph.ainvoke({"request": req})
        return out["response"]  # type: ignore[no-any-return]

    async def run_refund(self, req: RefundRequest) -> RefundResponse:
        out = await self.refund_graph.ainvoke({"request": req})
        return out["response"]  # type: ignore[no-any-return]

    async def run_status(self, req: OrderStatusRequest) -> OrderStatusResponse:
        out = await self.status_graph.ainvoke({"request": req})
        return out["response"]  # type: ignore[no-any-return]


def create_langgraph_app(
    *,
    db_path: str = ":memory:",
    initial_stock: dict[str, int] | None = None,
    fraud_fail_first_n: int = 0,
) -> tuple[FastAPI, LangGraphContainer, LangGraphOrderWorkflows]:
    """Create a FastAPI app backed by LangGraph StateGraph workflows."""
    container = LangGraphContainer(
        order_repo=SQLiteOrderRepository(db_path=db_path),
        inventory=InventoryService(initial_stock=initial_stock),
        fraud_service=FraudScoringService(fail_first_n_calls=fraud_fail_first_n),
        audit_log=AuditLogCollector(),
        notifier=NotificationCollector(),
    )
    workflows = LangGraphOrderWorkflows(container)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await container.order_repo.initialize()
        try:
            yield
        finally:
            await container.order_repo.close()

    app = FastAPI(title="LangGraph Baseline", version="0.1.0", lifespan=lifespan)

    @app.post("/api/v1/orders/checkout", response_model=CheckoutResponse, status_code=201)
    async def checkout_ep(payload: CheckoutRequest) -> CheckoutResponse:
        return await workflows.run_checkout(payload)

    @app.post("/api/v1/orders/refund", response_model=RefundResponse)
    async def refund_ep(payload: RefundRequest) -> RefundResponse:
        return await workflows.run_refund(payload)

    @app.get("/api/v1/orders/{order_id}", response_model=OrderStatusResponse)
    async def status_ep(order_id: str, include_items: bool = True) -> OrderStatusResponse:
        return await workflows.run_status(
            OrderStatusRequest(order_id=order_id, include_items=include_items)
        )

    return app, container, workflows
