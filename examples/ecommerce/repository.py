"""Async SQLite repository and domain services for the E-Commerce example."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

import aiosqlite

from examples.ecommerce.models import OrderItem, OrderRecord, OrderStatus


class TransientFraudServiceError(RuntimeError):
    """Simulated transient network failure from the external fraud scorer."""


class OutOfStockError(ValueError):
    """Raised when requested SKU quantity exceeds available warehouse stock."""


class OrderNotFoundError(LookupError):
    """Raised when an order cannot be found in persistence."""


class OrderRepository(Protocol):
    """Persistence contract for e-commerce orders."""

    async def initialize(self) -> None: ...

    async def save(self, order: OrderRecord) -> OrderRecord: ...

    async def get(self, order_id: str) -> OrderRecord | None: ...

    async def close(self) -> None: ...


class SQLiteOrderRepository:
    """Async SQLite order repository backed by ``aiosqlite`` (zero Docker needed)."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def _connection(self) -> aiosqlite.Connection:
        if self._conn is None:
            self._conn = await aiosqlite.connect(self._db_path)
            if self._db_path != ":memory:":
                await self._conn.execute("PRAGMA journal_mode=WAL;")
                await self._conn.execute("PRAGMA synchronous=NORMAL;")
            await self._conn.execute(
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
            await self._conn.commit()
        return self._conn

    async def initialize(self) -> None:
        await self._connection()

    async def save(self, order: OrderRecord) -> OrderRecord:
        conn = await self._connection()
        items_json = json.dumps([item.model_dump() for item in order.items])
        await conn.execute(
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
        await conn.commit()
        return order

    async def get(self, order_id: str) -> OrderRecord | None:
        conn = await self._connection()
        async with conn.execute(
            """
            SELECT order_id, customer_id, customer_email, items_json,
                   total_amount, status, risk_score, shipping_tier,
                   refund_reason, created_at
            FROM orders WHERE order_id = ?
            """,
            (order_id,),
        ) as cursor:
            row = await cursor.fetchone()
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

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None


class InventoryService:
    """In-memory warehouse stock ledger supporting Saga reserve & release."""

    def __init__(self, initial_stock: dict[str, int] | None = None) -> None:
        self._stock: dict[str, int] = dict(
            initial_stock
            if initial_stock is not None
            else {
                "SKU-LAPTOP": 25,
                "SKU-KEYBOARD": 100,
                "SKU-MONITOR": 40,
                "SKU-HEADPHONES": 60,
            }
        )

    def available(self, sku: str) -> int:
        return self._stock.get(sku, 0)

    async def reserve(self, items: list[OrderItem]) -> dict[str, int]:
        for item in items:
            if self._stock.get(item.sku, 0) < item.quantity:
                avail = self._stock.get(item.sku, 0)
                raise OutOfStockError(
                    f"Insufficient stock for {item.sku}: "
                    f"requested {item.quantity}, available {avail}"
                )
        reserved: dict[str, int] = {}
        for item in items:
            self._stock[item.sku] -= item.quantity
            reserved[item.sku] = reserved.get(item.sku, 0) + item.quantity
        return reserved

    async def release(self, reserved: dict[str, int]) -> None:
        for sku, qty in reserved.items():
            self._stock[sku] = self._stock.get(sku, 0) + qty


class FraudScoringService:
    """Risk scorer supporting deterministic scoring and simulated transient errors."""

    def __init__(self, *, fail_first_n_calls: int = 0) -> None:
        self._remaining_failures = fail_first_n_calls
        self.call_count = 0

    async def score(self, request_total: float, country: str, email: str) -> float:
        self.call_count += 1
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise TransientFraudServiceError(
                "Upstream fraud service temporarily unavailable"
            )

        score = 0.1
        if request_total >= 5000.0:
            score += 0.7
        elif request_total >= 2000.0:
            score += 0.3
        if country.upper() not in {"PL", "DE", "US", "GB", "FR"}:
            score += 0.25
        if email.endswith(".suspicious"):
            score += 0.6
        return min(round(score, 2), 1.0)


@dataclass
class AuditLogCollector:
    """Collects structured audit entries emitted by ``AuditEmissionPoint``."""

    entries: list[dict[str, object]] = field(default_factory=list)

    async def record(self, event_type: str, order_id: str, status: str) -> None:
        self.entries.append(
            {"event_type": event_type, "order_id": order_id, "status": status}
        )


@dataclass
class NotificationCollector:
    """Collects outbound notifications emitted by ``NotificationEmissionPoint``."""

    sent: list[dict[str, object]] = field(default_factory=list)

    async def notify(self, channel: str, order_id: str, message: str) -> None:
        self.sent.append({"channel": channel, "order_id": order_id, "message": message})
