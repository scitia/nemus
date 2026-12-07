"""Idiomatic Django + Django Ninja baseline for the E-Commerce specification.

Self-contained Django application (no manage.py scaffolding needed) exposing the
exact same 3 REST endpoints, synchronous SQLite persistence, retry policy via
``tenacity``, Saga inventory rollback, OpenTelemetry spans, and Prometheus metrics.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import django
from django.conf import settings

if not settings.configured:
    settings.configure(
        DEBUG=False,
        SECRET_KEY="benchmark-secret-key",
        ALLOWED_HOSTS=["*"],
        ROOT_URLCONF=__name__,
        MIDDLEWARE=[],
    )
    django.setup()

from django.core.asgi import get_asgi_application
from django.http import HttpRequest, HttpResponse
from django.urls import path
from ninja import NinjaAPI
from ninja.errors import HttpError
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
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from examples.ecommerce.models import (
    CheckoutRequest,
    CheckoutResponse,
    OrderItem,
    OrderRecord,
    OrderStatus,
    OrderStatusResponse,
    RefundRequest,
    RefundResponse,
)
from examples.ecommerce.repository import OutOfStockError, TransientFraudServiceError


class SyncSQLiteOrderRepository:
    """Synchronous SQLite repository matching traditional Django DB access."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        if db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                customer_email TEXT NOT NULL,
                items_json TEXT NOT NULL,
                total_amount REAL NOT NULL,
                status TEXT NOT NULL,
                risk_score REAL NOT NULL,
                shipping_tier TEXT NOT NULL,
                refund_reason TEXT,
                created_at TEXT NOT NULL
            )
            """
        )
        self._conn.commit()

    def save(self, order: OrderRecord) -> OrderRecord:
        items_json = json.dumps([item.model_dump() for item in order.items])
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO orders (
                    order_id, customer_id, customer_email, items_json,
                    total_amount, status, risk_score, shipping_tier,
                    refund_reason, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    status = excluded.status,
                    refund_reason = excluded.refund_reason,
                    shipping_tier = excluded.shipping_tier
                """,
                (
                    order.order_id,
                    order.customer_id,
                    order.customer_email,
                    items_json,
                    order.total_amount,
                    order.status.value,
                    order.risk_score,
                    order.shipping_tier,
                    order.refund_reason,
                    order.created_at.isoformat(),
                ),
            )
            self._conn.commit()
        return order

    def get(self, order_id: str) -> OrderRecord | None:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT order_id, customer_id, customer_email, items_json,
                       total_amount, status, risk_score, shipping_tier,
                       refund_reason, created_at
                FROM orders WHERE order_id = ?
                """,
                (order_id,),
            )
            row = cur.fetchone()
        if row is None:
            return None
        items = [OrderItem.model_validate(raw) for raw in json.loads(row[3])]
        return OrderRecord(
            order_id=row[0],
            customer_id=row[1],
            customer_email=row[2],
            items=items,
            total_amount=float(row[4]),
            status=OrderStatus(row[5]),
            risk_score=float(row[6]),
            shipping_tier=row[7],
            refund_reason=row[8],
            created_at=datetime.fromisoformat(row[9]),
        )

    def close(self) -> None:
        self._conn.close()


@dataclass
class DjangoServiceContainer:
    """In-process state container for the Django Ninja baseline."""

    order_repo: SyncSQLiteOrderRepository
    stock: dict[str, int] = field(
        default_factory=lambda: {
            "SKU-LAPTOP": 25,
            "SKU-KEYBOARD": 100,
            "SKU-MONITOR": 40,
            "SKU-HEADPHONES": 60,
        }
    )
    audit_entries: list[dict[str, object]] = field(default_factory=list)
    notifications: list[dict[str, object]] = field(default_factory=list)
    prom_registry: CollectorRegistry = field(default_factory=CollectorRegistry)
    io_delay_seconds: float = 0.0

    def reserve_stock(self, items: list[OrderItem]) -> dict[str, int]:
        if self.io_delay_seconds > 0:
            time.sleep(self.io_delay_seconds)
        for item in items:
            if self.stock.get(item.sku, 0) < item.quantity:
                raise OutOfStockError(f"Insufficient stock for {item.sku}")
        reserved: dict[str, int] = {}
        for item in items:
            self.stock[item.sku] -= item.quantity
            reserved[item.sku] = reserved.get(item.sku, 0) + item.quantity
        return reserved

    def release_stock(self, reserved: dict[str, int]) -> None:
        for sku, qty in reserved.items():
            self.stock[sku] = self.stock.get(sku, 0) + qty

    def score_fraud(self, total: float, country: str, email: str) -> float:
        if self.io_delay_seconds > 0:
            time.sleep(self.io_delay_seconds)
        score = 0.1
        if total >= 5000.0:
            score += 0.7
        elif total >= 2000.0:
            score += 0.3
        if country.upper() not in {"PL", "DE", "US", "GB", "FR"}:
            score += 0.25
        if email.endswith(".suspicious"):
            score += 0.6
        return min(round(score, 2), 1.0)


class DjangoOrderService:
    """Traditional synchronous Django service layer with retry, Saga, and metrics."""

    def __init__(self, container: DjangoServiceContainer, tracer: Tracer) -> None:
        self._c = container
        self._tracer = tracer
        self._pool = ThreadPoolExecutor(max_workers=4)
        self._flow_total = Counter(
            "baseline_django_flow_executions_total",
            "Total Django flow executions",
            ["flow", "status"],
            registry=container.prom_registry,
        )
        self._flow_duration = Histogram(
            "baseline_django_flow_duration_seconds",
            "Django flow duration in seconds",
            ["flow"],
            registry=container.prom_registry,
        )

    def _score_with_retry(self, total: float, country: str, email: str) -> float:
        for attempt in Retrying(
            stop=stop_after_attempt(3),
            wait=wait_exponential(multiplier=0.01, min=0.01, max=5.0),
            retry=retry_if_exception_type(TransientFraudServiceError),
            reraise=True,
        ):
            with attempt:
                return self._c.score_fraud(total, country, email)
        raise RuntimeError("unreachable")  # pragma: no cover

    def checkout(self, req: CheckoutRequest) -> CheckoutResponse:
        started = time.perf_counter()
        reserved: dict[str, int] | None = None
        with self._tracer.start_as_current_span("django.flow.order_checkout") as span:
            try:
                total = round(
                    sum(item.quantity * item.unit_price for item in req.items), 2
                )
                if total <= 0:
                    raise ValueError("Order total must be positive")

                inv_future = self._pool.submit(self._c.reserve_stock, req.items)
                fraud_future = self._pool.submit(
                    self._score_with_retry,
                    total,
                    req.shipping_country,
                    req.customer_email,
                )
                reserved = inv_future.result(timeout=2.0)
                risk_score = fraud_future.result(timeout=2.0)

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
                    order_id=f"ORD-{uuid.uuid4().hex[:8].upper()}",
                    customer_id=req.customer_id,
                    customer_email=req.customer_email,
                    items=req.items,
                    total_amount=total,
                    status=status,
                    risk_score=risk_score,
                    shipping_tier=shipping_tier,
                    created_at=datetime.now(UTC),
                )
                saved = self._c.order_repo.save(record)
                self._c.audit_entries.append(
                    {
                        "event_type": "order_checkout",
                        "order_id": saved.order_id,
                        "status": str(saved.status),
                    }
                )
                self._c.notifications.append(
                    {
                        "channel": "email",
                        "order_id": saved.order_id,
                        "message": f"Order {saved.order_id} is now {saved.status}",
                    }
                )
                span.set_status(Status(StatusCode.OK))
                self._flow_total.labels(flow="order_checkout", status="ok").inc()
                return CheckoutResponse(
                    order_id=saved.order_id,
                    status=saved.status,
                    total_amount=saved.total_amount,
                    risk_score=saved.risk_score,
                    shipping_tier=saved.shipping_tier,
                )
            except Exception as exc:
                if reserved is not None:
                    self._c.release_stock(reserved)
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                self._flow_total.labels(flow="order_checkout", status="error").inc()
                raise
            finally:
                self._flow_duration.labels(flow="order_checkout").observe(
                    time.perf_counter() - started
                )

    def refund(self, req: RefundRequest) -> RefundResponse:
        started = time.perf_counter()
        with self._tracer.start_as_current_span("django.flow.order_refund") as span:
            try:
                order = self._c.order_repo.get(req.order_id)
                if order is None:
                    raise HttpError(404, f"Order '{req.order_id}' does not exist")
                eligible = (
                    req.requested_amount <= 500.0
                    and req.requested_amount <= order.total_amount
                )
                updated = order.model_copy(
                    update={
                        "status": (
                            OrderStatus.REFUNDED
                            if eligible
                            else OrderStatus.REFUND_ESCALATED
                        ),
                        "refund_reason": req.reason,
                    }
                )
                saved = self._c.order_repo.save(updated)
                self._c.audit_entries.append(
                    {
                        "event_type": "order_refund",
                        "order_id": saved.order_id,
                        "status": str(saved.status),
                    }
                )
                self._c.notifications.append(
                    {
                        "channel": "email",
                        "order_id": saved.order_id,
                        "message": f"Order {saved.order_id} is now {saved.status}",
                    }
                )
                span.set_status(Status(StatusCode.OK))
                self._flow_total.labels(flow="order_refund", status="ok").inc()
                return RefundResponse(
                    order_id=saved.order_id,
                    status=saved.status,
                    approved_amount=req.requested_amount,
                    requires_manual_review=not eligible,
                )
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                self._flow_total.labels(flow="order_refund", status="error").inc()
                raise
            finally:
                self._flow_duration.labels(flow="order_refund").observe(
                    time.perf_counter() - started
                )

    def get_status(
        self, order_id: str, *, include_items: bool = True
    ) -> OrderStatusResponse:
        order = self._c.order_repo.get(order_id)
        if order is None:
            raise HttpError(404, f"Order '{order_id}' does not exist")
        return OrderStatusResponse(
            order_id=order.order_id,
            customer_id=order.customer_id,
            status=order.status,
            total_amount=order.total_amount,
            shipping_tier=order.shipping_tier,
            items=order.items if include_items else None,
        )

    def close(self) -> None:
        self._pool.shutdown(wait=False)
        self._c.order_repo.close()


_ACTIVE_SERVICE: DjangoOrderService | None = None
_ACTIVE_CONTAINER: DjangoServiceContainer | None = None
urlpatterns: list[Any] = []


def create_django_asgi_app(
    *,
    db_path: str = ":memory:",
    io_delay_seconds: float = 0.0,
    prometheus_registry: CollectorRegistry | None = None,
    otel_tracer: Tracer | None = None,
) -> tuple[Any, DjangoServiceContainer, DjangoOrderService]:
    """Configure an in-process Django + Django Ninja ASGI application."""
    global _ACTIVE_SERVICE, _ACTIVE_CONTAINER, urlpatterns

    if not settings.configured:
        settings.configure(
            DEBUG=False,
            SECRET_KEY="benchmark-secret-key",
            ALLOWED_HOSTS=["*"],
            ROOT_URLCONF=__name__,
            MIDDLEWARE=[],
        )
        django.setup()

    container = DjangoServiceContainer(
        order_repo=SyncSQLiteOrderRepository(db_path=db_path),
        prom_registry=prometheus_registry or CollectorRegistry(),
        io_delay_seconds=io_delay_seconds,
    )
    tracer = otel_tracer or otel_trace.get_tracer("baseline.django")
    service = DjangoOrderService(container, tracer)
    _ACTIVE_CONTAINER = container
    _ACTIVE_SERVICE = service

    api = NinjaAPI(title="Django Ninja Baseline", urls_namespace=f"ninja_{uuid.uuid4().hex[:6]}")

    @api.post("/v1/orders/checkout", response={201: CheckoutResponse})
    def checkout_view(
        request: HttpRequest, payload: CheckoutRequest
    ) -> tuple[int, CheckoutResponse]:
        return 201, service.checkout(payload)

    @api.post("/v1/orders/refund", response=RefundResponse)
    def refund_view(request: HttpRequest, payload: RefundRequest) -> RefundResponse:
        return service.refund(payload)

    @api.get("/v1/orders/{order_id}", response=OrderStatusResponse)
    def status_view(
        request: HttpRequest, order_id: str, include_items: bool = True
    ) -> OrderStatusResponse:
        return service.get_status(order_id, include_items=include_items)

    def metrics_view(request: HttpRequest) -> HttpResponse:
        return HttpResponse(
            generate_latest(container.prom_registry),
            content_type=CONTENT_TYPE_LATEST,
        )

    urlpatterns = [
        path("api/", api.urls),
        path("metrics", metrics_view),
    ]
    from django.urls import clear_url_caches

    clear_url_caches()
    return get_asgi_application(), container, service
