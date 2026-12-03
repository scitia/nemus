"""Pydantic v2 domain models for the E-Commerce reference application."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, Field


class OrderStatus(StrEnum):
    """Lifecycle states of an e-commerce order."""

    SCHEDULED_STANDARD = "SCHEDULED_STANDARD"
    SCHEDULED_EXPRESS = "SCHEDULED_EXPRESS"
    MANUAL_REVIEW = "MANUAL_REVIEW"
    REFUNDED = "REFUNDED"
    REFUND_ESCALATED = "REFUND_ESCALATED"


class OrderItem(BaseModel):
    """Single line item inside a customer checkout request."""

    sku: str = Field(min_length=1)
    quantity: int = Field(gt=0)
    unit_price: float = Field(gt=0)


class CheckoutRequest(BaseModel):
    """Input payload for the ``order_checkout`` business flow."""

    customer_id: str = Field(min_length=1)
    customer_email: str = Field(min_length=3)
    items: list[OrderItem] = Field(min_length=1)
    express_shipping: bool = False
    shipping_country: str = Field(default="PL", min_length=2, max_length=2)


class RefundRequest(BaseModel):
    """Input payload for the ``order_refund`` business flow."""

    order_id: str = Field(min_length=1)
    reason: str = Field(min_length=3)
    requested_amount: float = Field(gt=0)


class OrderStatusRequest(BaseModel):
    """Input payload for the ``order_status`` query flow."""

    order_id: str = Field(min_length=1)
    include_items: bool = True


class OrderRecord(BaseModel):
    """Persisted order aggregate stored in SQLite."""

    order_id: str
    customer_id: str
    customer_email: str
    items: list[OrderItem]
    total_amount: float
    status: OrderStatus
    risk_score: float
    shipping_tier: str
    refund_reason: str | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class CheckoutResponse(BaseModel):
    """HTTP response returned by ``order_checkout``."""

    order_id: str
    status: OrderStatus
    total_amount: float
    risk_score: float
    shipping_tier: str


class RefundResponse(BaseModel):
    """HTTP response returned by ``order_refund``."""

    order_id: str
    status: OrderStatus
    approved_amount: float
    requires_manual_review: bool


class OrderStatusResponse(BaseModel):
    """HTTP response returned by ``order_status``."""

    order_id: str
    customer_id: str
    status: OrderStatus
    total_amount: float
    shipping_tier: str
    items: list[OrderItem] | None = None
