"""Idiomatic Pure FastAPI baseline implementing the E-Commerce specification.

Written as a senior FastAPI team would structure a production service layer:
- ``asyncio.gather`` for concurrent inventory reservation & fraud scoring
- ``tenacity.AsyncRetrying`` + ``asyncio.wait_for`` for resilience
- Explicit ``try/except`` Saga rollback releasing inventory on downstream failure
- Manual OpenTelemetry spans and Prometheus counters/histograms
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import Depends, FastAPI, HTTPException, Response
from opentelemetry import trace as otel_trace
from opentelemetry.trace import Status, StatusCode, Tracer
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)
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


@dataclass
class PureFastAPIContainer:
    """Service container for the Pure FastAPI baseline."""

    order_repo: SQLiteOrderRepository
    inventory: InventoryService
    fraud_service: FraudScoringService
    audit_log: AuditLogCollector
    notifier: NotificationCollector
    prom_registry: CollectorRegistry


class OrderService:
    """Hand-written async service layer with manual retry, Saga, OTel, and Prometheus."""

    def __init__(
        self,
        container: PureFastAPIContainer,
        tracer: Tracer,
    ) -> None:
        self._c = container
        self._tracer = tracer
        self._flow_total = Counter(
            "baseline_fastapi_flow_executions_total",
            "Total flow executions",
            ["flow", "status"],
            registry=container.prom_registry,
        )
        self._flow_duration = Histogram(
            "baseline_fastapi_flow_duration_seconds",
            "Flow duration in seconds",
            ["flow"],
            registry=container.prom_registry,
        )
        self._retries = Counter(
            "baseline_fastapi_retries_total",
            "Retry attempts",
            ["flow", "node"],
            registry=container.prom_registry,
        )
        self._compensations = Counter(
            "baseline_fastapi_compensations_total",
            "Saga compensations",
            ["flow", "node", "status"],
            registry=container.prom_registry,
        )

    async def _score_fraud_with_retry(
        self, total: float, country: str, email: str
    ) -> float:
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(3),
            wait=wait_exponential(multiplier=0.01, min=0.01, max=5.0),
            retry=retry_if_exception_type(TransientFraudServiceError),
            reraise=True,
        ):
            with attempt:
                if attempt.retry_state.attempt_number > 1:
                    self._retries.labels(
                        flow="order_checkout", node="assess_fraud_risk"
                    ).inc()
                return await asyncio.wait_for(
                    self._c.fraud_service.score(total, country, email),
                    timeout=2.0,
                )
        raise RuntimeError("unreachable")  # pragma: no cover

    async def checkout(self, req: CheckoutRequest) -> CheckoutResponse:
        started = time.perf_counter()
        reserved: dict[str, int] | None = None
        with self._tracer.start_as_current_span("fastapi.flow.order_checkout") as span:
            try:
                with self._tracer.start_as_current_span("fastapi.node.validate_order"):
                    total = round(
                        sum(item.quantity * item.unit_price for item in req.items), 2
                    )
                    if total <= 0:
                        raise ValueError("Order total must be positive")

                with self._tracer.start_as_current_span("fastapi.node.parallel_checks"):
                    reserved, risk_score = await asyncio.gather(
                        self._c.inventory.reserve(req.items),
                        self._score_fraud_with_retry(
                            total, req.shipping_country, req.customer_email
                        ),
                    )

                with self._tracer.start_as_current_span("fastapi.node.route_fulfillment"):
                    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
                    if risk_score >= 0.7:
                        status = OrderStatus.MANUAL_REVIEW
                        shipping_tier = "HOLD_MANUAL_REVIEW"
                    elif req.express_shipping:
                        status = OrderStatus.SCHEDULED_EXPRESS
                        shipping_tier = "EXPRESS_24H"
                    else:
                        status = OrderStatus.SCHEDULED_STANDARD
                        shipping_tier = "STANDARD_3_5D"

                    record = OrderRecord(
                        order_id=order_id,
                        customer_id=req.customer_id,
                        customer_email=req.customer_email,
                        items=req.items,
                        total_amount=total,
                        status=status,
                        risk_score=risk_score,
                        shipping_tier=shipping_tier,
                    )

                with self._tracer.start_as_current_span("fastapi.node.persist_order"):
                    saved = await self._c.order_repo.save(record)

                response = CheckoutResponse(
                    order_id=saved.order_id,
                    status=saved.status,
                    total_amount=saved.total_amount,
                    risk_score=saved.risk_score,
                    shipping_tier=saved.shipping_tier,
                )

                await self._c.audit_log.record(
                    "order_checkout", response.order_id, str(response.status)
                )
                await self._c.notifier.notify(
                    "email",
                    response.order_id,
                    f"Order {response.order_id} is now {response.status}",
                )

                span.set_status(Status(StatusCode.OK))
                self._flow_total.labels(flow="order_checkout", status="ok").inc()
                return response
            except Exception as exc:
                if reserved is not None:
                    try:
                        await self._c.inventory.release(reserved)
                        self._compensations.labels(
                            flow="order_checkout",
                            node="reserve_inventory",
                            status="ok",
                        ).inc()
                    except Exception:
                        self._compensations.labels(
                            flow="order_checkout",
                            node="reserve_inventory",
                            status="error",
                        ).inc()
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                self._flow_total.labels(flow="order_checkout", status="error").inc()
                raise
            finally:
                self._flow_duration.labels(flow="order_checkout").observe(
                    time.perf_counter() - started
                )

    async def refund(self, req: RefundRequest) -> RefundResponse:
        started = time.perf_counter()
        with self._tracer.start_as_current_span("fastapi.flow.order_refund") as span:
            try:
                order = await self._c.order_repo.get(req.order_id)
                if order is None:
                    raise HTTPException(
                        status_code=404, detail=f"Order '{req.order_id}' does not exist"
                    )

                eligible = (
                    req.requested_amount <= 500.0
                    and req.requested_amount <= order.total_amount
                )
                if eligible:
                    updated = order.model_copy(
                        update={
                            "status": OrderStatus.REFUNDED,
                            "refund_reason": req.reason,
                        }
                    )
                    manual_review = False
                else:
                    updated = order.model_copy(
                        update={
                            "status": OrderStatus.REFUND_ESCALATED,
                            "refund_reason": req.reason,
                        }
                    )
                    manual_review = True

                saved = await self._c.order_repo.save(updated)
                response = RefundResponse(
                    order_id=saved.order_id,
                    status=saved.status,
                    approved_amount=req.requested_amount,
                    requires_manual_review=manual_review,
                )

                await self._c.audit_log.record(
                    "order_refund", response.order_id, str(response.status)
                )
                await self._c.notifier.notify(
                    "email",
                    response.order_id,
                    f"Order {response.order_id} is now {response.status}",
                )

                span.set_status(Status(StatusCode.OK))
                self._flow_total.labels(flow="order_refund", status="ok").inc()
                return response
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                self._flow_total.labels(flow="order_refund", status="error").inc()
                raise
            finally:
                self._flow_duration.labels(flow="order_refund").observe(
                    time.perf_counter() - started
                )

    async def get_status(
        self, order_id: str, *, include_items: bool = True
    ) -> OrderStatusResponse:
        started = time.perf_counter()
        with self._tracer.start_as_current_span("fastapi.flow.order_status") as span:
            try:
                order = await self._c.order_repo.get(order_id)
                if order is None:
                    raise HTTPException(
                        status_code=404, detail=f"Order '{order_id}' does not exist"
                    )
                response = OrderStatusResponse(
                    order_id=order.order_id,
                    customer_id=order.customer_id,
                    status=order.status,
                    total_amount=order.total_amount,
                    shipping_tier=order.shipping_tier,
                    items=order.items if include_items else None,
                )
                span.set_status(Status(StatusCode.OK))
                self._flow_total.labels(flow="order_status", status="ok").inc()
                return response
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                self._flow_total.labels(flow="order_status", status="error").inc()
                raise
            finally:
                self._flow_duration.labels(flow="order_status").observe(
                    time.perf_counter() - started
                )


def create_pure_fastapi_app(
    *,
    db_path: str = ":memory:",
    initial_stock: dict[str, int] | None = None,
    fraud_fail_first_n: int = 0,
    prometheus_registry: CollectorRegistry | None = None,
    otel_tracer: Tracer | None = None,
) -> tuple[FastAPI, PureFastAPIContainer, OrderService]:
    """Build the Pure FastAPI baseline app, container, and service."""
    container = PureFastAPIContainer(
        order_repo=SQLiteOrderRepository(db_path=db_path),
        inventory=InventoryService(initial_stock=initial_stock),
        fraud_service=FraudScoringService(fail_first_n_calls=fraud_fail_first_n),
        audit_log=AuditLogCollector(),
        notifier=NotificationCollector(),
        prom_registry=prometheus_registry or CollectorRegistry(),
    )
    tracer = otel_tracer or otel_trace.get_tracer("baseline.fastapi")
    service = OrderService(container, tracer)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await container.order_repo.initialize()
        try:
            yield
        finally:
            await container.order_repo.close()

    async def get_service() -> OrderService:
        return service

    app = FastAPI(title="Pure FastAPI Baseline", version="0.1.0", lifespan=lifespan)

    @app.post(
        "/api/v1/orders/checkout",
        response_model=CheckoutResponse,
        status_code=201,
        tags=["Orders"],
    )
    async def checkout_endpoint(
        payload: CheckoutRequest,
        svc: OrderService = Depends(get_service),
    ) -> CheckoutResponse:
        return await svc.checkout(payload)

    @app.post(
        "/api/v1/orders/refund",
        response_model=RefundResponse,
        status_code=200,
        tags=["Orders"],
    )
    async def refund_endpoint(
        payload: RefundRequest,
        svc: OrderService = Depends(get_service),
    ) -> RefundResponse:
        return await svc.refund(payload)

    @app.get(
        "/api/v1/orders/{order_id}",
        response_model=OrderStatusResponse,
        status_code=200,
        tags=["Orders"],
    )
    async def status_endpoint(
        order_id: str,
        include_items: bool = True,
        svc: OrderService = Depends(get_service),
    ) -> OrderStatusResponse:
        return await svc.get_status(order_id, include_items=include_items)

    @app.get("/metrics", include_in_schema=False)
    async def metrics_endpoint() -> Response:
        return Response(
            content=generate_latest(container.prom_registry),
            media_type=CONTENT_TYPE_LATEST,
        )

    return app, container, service
