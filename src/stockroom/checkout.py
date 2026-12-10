"""Checkout: reserve the stock, charge the shopper, mark the order paid, announce it.

The four steps talk to three different systems (the primary database, the payment
service and the message broker), and nothing makes them happen all together or not at
all. The course breaks each step on purpose. The settings in config.py switch between
the version with the bug and the version without it.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

import psycopg
from psycopg import errors
from psycopg_pool import ConnectionPool

from .config import Settings
from .db import ISOLATION
from .payments import ChargeResult, PaymentFailed


class CheckoutError(Exception):
    """A checkout the store refused. `reason` is shown to the shopper."""

    status = 409

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class SoldOut(CheckoutError):
    pass


class LimitReached(CheckoutError):
    pass


class UnknownItem(CheckoutError):
    status = 404


class PaymentDeclined(CheckoutError):
    status = 502


@dataclass
class Line:
    sku: str
    name: str
    product_id: int
    quantity: int
    price_cents: int
    units_left: int  # after this order, as checkout saw it


@dataclass
class Order:
    order_id: int
    customer: str
    status: str
    total_cents: int
    lines: list[Line]
    charge_id: str | None = None
    payment_attempts: int = 0
    transaction_attempts: int = 1
    event_published: bool | None = None
    paid_at: str | None = None
    notes: list[str] = field(default_factory=list)


Charger = Callable[[int, str, int], ChargeResult]
Publisher = Callable[[dict, str], bool]


def place_order(
    settings: Settings,
    pool: ConnectionPool,
    customer_email: str,
    items: list[tuple[str, int]],
    charge: Charger,
    publish: Publisher | None = None,
) -> Order:
    """Runs a whole checkout and returns the order, or raises a CheckoutError."""
    if not items:
        raise CheckoutError("the cart is empty")

    # Step 1: reserve the stock and create the order, in one database transaction.
    order = _reserve_with_retries(settings, pool, customer_email, items)

    # Step 2: charge the shopper, through the network, in a different system.
    try:
        result = charge(order.order_id, customer_email, order.total_cents)
    except PaymentFailed as exc:
        _cancel(pool, order)
        order.status = "payment_failed"
        raise PaymentDeclined(f"payment failed for order {order.order_id}: {exc}") from exc
    order.charge_id = result.charge_id
    order.payment_attempts = result.attempts

    # Step 3: mark the order paid.
    with pool.connection() as conn, conn.transaction():
        paid_at = conn.execute(
            "UPDATE orders SET status = 'paid', charge_id = %s, paid_at = now()"
            " WHERE id = %s RETURNING paid_at",
            (order.charge_id, order.order_id),
        ).fetchone()[0]
    order.status = "paid"
    order.paid_at = paid_at.astimezone(UTC).isoformat(timespec="milliseconds")

    # Step 4: announce the order to everything that builds data from orders. This happens
    # after the commit, so if it fails, the order is paid but the announcement is lost.
    if publish is not None:
        order.event_published = publish(order_paid_event(order), str(order.order_id))
    return order


def order_paid_event(order: Order) -> dict:
    return {
        "type": "order_paid",
        "order_id": order.order_id,
        "customer": order.customer,
        "total_cents": order.total_cents,
        "paid_at": order.paid_at,
        "items": [
            {
                "sku": line.sku,
                "name": line.name,
                "quantity": line.quantity,
                "price_cents": line.price_cents,
                "units_left": line.units_left,
            }
            for line in order.lines
        ],
    }


# ---------------------------------------------------------------------------
# Step 1 in detail
# ---------------------------------------------------------------------------


def _reserve_with_retries(
    settings: Settings, pool: ConnectionPool, customer_email: str, items: list[tuple[str, int]]
) -> Order:
    """Runs the reservation transaction, again if the database aborted it to stay serializable."""
    attempts = 0
    while True:
        attempts += 1
        try:
            order = _reserve(settings, pool, customer_email, items)
            order.transaction_attempts = attempts
            return order
        except (errors.SerializationFailure, errors.DeadlockDetected):
            if attempts > settings.serialization_retries:
                raise CheckoutError(
                    "the store is busy, please try again (the database aborted the checkout"
                    f" {attempts} times to keep it serializable)"
                ) from None


def _reserve(
    settings: Settings, pool: ConnectionPool, customer_email: str, items: list[tuple[str, int]]
) -> Order:
    with pool.connection() as conn:
        conn.isolation_level = ISOLATION[settings.isolation]
        with conn.transaction():
            customer_id = _customer_id(conn, customer_email)
            lines = [_reserve_line(settings, conn, customer_id, sku, qty) for sku, qty in items]
            total = sum(line.quantity * line.price_cents for line in lines)
            order_id = conn.execute(
                "INSERT INTO orders (customer_id, status, total_cents)"
                " VALUES (%s, 'pending_payment', %s) RETURNING id",
                (customer_id, total),
            ).fetchone()[0]
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO order_items (order_id, product_id, quantity, price_cents)"
                    " VALUES (%s, %s, %s, %s)",
                    [(order_id, ln.product_id, ln.quantity, ln.price_cents) for ln in lines],
                )
    return Order(order_id, customer_email, "pending_payment", total, lines)


def _customer_id(conn: psycopg.Connection, email: str) -> int:
    row = conn.execute("SELECT id FROM customers WHERE email = %s", (email,)).fetchone()
    if row is None:
        raise UnknownItem(f"no customer with the email {email}")
    return row[0]


def _reserve_line(
    settings: Settings, conn: psycopg.Connection, customer_id: int, sku: str, qty: int
) -> Line:
    if qty < 1:
        raise CheckoutError("quantity must be at least 1")
    row = conn.execute(
        "SELECT p.id, p.name, p.price_cents, p.stock, f.quantity, f.per_customer_limit"
        " FROM products p LEFT JOIN flash_sales f ON f.product_id = p.id WHERE p.sku = %s",
        (sku,),
    ).fetchone()
    if row is None:
        raise UnknownItem(f"no product with the SKU {sku}")
    product_id, name, price, stock, sale_quantity, per_customer_limit = row

    if sale_quantity is not None:
        units_left = _check_flash_sale(
            settings, conn, product_id, customer_id, qty, sale_quantity, per_customer_limit, name
        )
    elif settings.stock_update == "atomic":
        units_left = _take_stock_atomically(conn, product_id, qty, name)
    else:
        units_left = _take_stock_read_then_write(settings, conn, product_id, qty, stock, name)
    return Line(sku, name, product_id, qty, price, units_left)


def _take_stock_read_then_write(
    settings: Settings, conn: psycopg.Connection, product_id: int, qty: int, stock: int, name: str
) -> int:
    # Read the count (above), decide in Python, write the new count back. Two checkouts that
    # read the same count both write "count minus one", and one sale disappears from the count.
    _pause(settings)
    if stock < qty:
        raise SoldOut(f"{name} is sold out")
    new_stock = stock - qty
    conn.execute("UPDATE products SET stock = %s WHERE id = %s", (new_stock, product_id))
    return new_stock


def _take_stock_atomically(conn: psycopg.Connection, product_id: int, qty: int, name: str) -> int:
    # The database checks and subtracts in one statement, holding a lock on the row.
    row = conn.execute(
        "UPDATE products SET stock = stock - %s WHERE id = %s AND stock >= %s RETURNING stock",
        (qty, product_id, qty),
    ).fetchone()
    if row is None:
        raise SoldOut(f"{name} is sold out")
    return row[0]


def _check_flash_sale(
    settings: Settings,
    conn: psycopg.Connection,
    product_id: int,
    customer_id: int,
    qty: int,
    sale_quantity: int,
    per_customer_limit: int,
    name: str,
) -> int:
    # Count what's already ordered, decide, then insert a new order line (in _reserve).
    # No row is updated, so row locks can't help: two checkouts can both see one parka
    # left and both insert an order for it. Only serializable isolation stops that.
    sold, mine = conn.execute(
        "SELECT COALESCE(SUM(oi.quantity), 0),"
        " COALESCE(SUM(oi.quantity) FILTER (WHERE o.customer_id = %s), 0)"
        " FROM order_items oi JOIN orders o ON o.id = oi.order_id"
        " WHERE oi.product_id = %s AND o.status <> 'payment_failed'",
        (customer_id, product_id),
    ).fetchone()
    _pause(settings)
    if sold + qty > sale_quantity:
        raise SoldOut(f"{name} is sold out")
    if mine + qty > per_customer_limit:
        raise LimitReached(f"{name} is limited to {per_customer_limit} per customer")
    return sale_quantity - sold - qty


def _pause(settings: Settings) -> None:
    if settings.checkout_pause_ms > 0:
        time.sleep(settings.checkout_pause_ms / 1000)


def _cancel(pool: ConnectionPool, order: Order) -> None:
    """Marks an unpaid order failed and puts its stock back."""
    with pool.connection() as conn, conn.transaction():
        conn.execute("UPDATE orders SET status = 'payment_failed' WHERE id = %s", (order.order_id,))
        for line in order.lines:
            conn.execute(
                "UPDATE products SET stock = stock + %s WHERE id = %s"
                " AND NOT EXISTS (SELECT 1 FROM flash_sales WHERE product_id = %s)",
                (line.quantity, line.product_id, line.product_id),
            )


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")
