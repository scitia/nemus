"""Per-run isolated stores for each E-Commerce business flow."""

from __future__ import annotations

from dataclasses import dataclass, field

from examples.ecommerce.models import (
    CheckoutRequest,
    OrderRecord,
    OrderStatusRequest,
    RefundRequest,
)


@dataclass
class CheckoutStore:
    """Mutable state scoped to a single ``order_checkout`` execution."""

    request: CheckoutRequest | None = None
    total_amount: float = 0.0
    reserved_items: dict[str, int] = field(default_factory=dict)
    risk_score: float = 0.0
    order_record: OrderRecord | None = None


@dataclass
class RefundStore:
    """Mutable state scoped to a single ``order_refund`` execution."""

    request: RefundRequest | None = None
    loaded_order: OrderRecord | None = None
    requires_manual_review: bool = False


@dataclass
class LookupStore:
    """Mutable state scoped to a single ``order_status`` execution."""

    request: OrderStatusRequest | None = None
