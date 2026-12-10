"""A flash sale in a box: many shoppers check out the same product at the same moment."""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass

import httpx
import psycopg

from .config import Settings


@dataclass
class SaleReport:
    sku: str
    shoppers: int
    responses: Counter
    offered: int
    sold: int
    stock_count_now: int
    charges: int

    @property
    def oversold(self) -> int:
        return max(0, self.sold - self.offered)

    def lines(self) -> list[str]:
        out = [f"Flash sale on {self.sku}: {self.shoppers} shoppers checked out at once."]
        for outcome, n in sorted(self.responses.items()):
            out.append(f"  {n:4d} × {outcome}")
        out.append(f"Units on offer:        {self.offered}")
        out.append(f"Units in orders:       {self.sold}")
        out.append(f"Stock count now says:  {self.stock_count_now}")
        out.append(f"Charges made:          {self.charges}")
        if self.oversold:
            out.append(f"OVERSOLD by {self.oversold}.")
        else:
            out.append("Not oversold.")
        return out


async def _checkout(
    client: httpx.AsyncClient, store: str, customer: str, sku: str, qty: int
) -> str:
    try:
        resp = await client.post(
            f"{store}/api/checkout",
            json={"customer": customer, "items": [{"sku": sku, "quantity": qty}]},
        )
    except httpx.TransportError as exc:
        return f"no answer ({type(exc).__name__})"
    if resp.status_code == 201:
        return "order placed"
    return f"{resp.status_code} {resp.json().get('error', '')}".strip()


async def _run(store: str, customers: list[str], sku: str, qty: int) -> Counter:
    limits = httpx.Limits(max_connections=len(customers))
    async with httpx.AsyncClient(timeout=60, limits=limits) as client:
        results = await asyncio.gather(*(_checkout(client, store, c, sku, qty) for c in customers))
    # Group refusals by kind, not by the exact product name in the message.
    return Counter(_short(r) for r in results)


def _short(result: str) -> str:
    if "sold out" in result:
        return "refused: sold out"
    if "per customer" in result:
        return "refused: limit per customer"
    return result


def run_flash_sale(
    settings: Settings,
    *,
    sku: str,
    shoppers: int,
    quantity: int = 1,
    same_customer: str | None = None,
    store_url: str = "http://localhost:8000",
) -> SaleReport:
    customers = (
        [same_customer] * shoppers
        if same_customer
        else [f"shopper{n:03d}@example.com" for n in range(1, shoppers + 1)]
    )
    with psycopg.connect(settings.primary_direct_dsn) as conn:
        before = conn.execute(
            "SELECT p.id, COALESCE(f.quantity, p.stock) FROM products p"
            " LEFT JOIN flash_sales f ON f.product_id = p.id WHERE p.sku = %s",
            (sku,),
        ).fetchone()
        if before is None:
            raise ValueError(f"no product with the SKU {sku}")
        product_id = before[0]
        already = _units_in_orders(conn, product_id)
    charges_before = _charge_count(settings)

    responses = asyncio.run(_run(store_url, customers, sku, quantity))

    with psycopg.connect(settings.primary_direct_dsn) as conn:
        sold_total = _units_in_orders(conn, product_id)
        stock_now = conn.execute(
            "SELECT stock FROM products WHERE id = %s", (product_id,)
        ).fetchone()[0]
        flash_quantity = conn.execute(
            "SELECT quantity FROM flash_sales WHERE product_id = %s", (product_id,)
        ).fetchone()
    charges = _charge_count(settings) - charges_before
    # For a regular product, "on offer" is the stock count before this run.
    offered = flash_quantity[0] - already if flash_quantity else before[1]
    return SaleReport(
        sku=sku,
        shoppers=shoppers,
        responses=responses,
        offered=offered,
        sold=sold_total - already,
        stock_count_now=stock_now if not flash_quantity else flash_quantity[0] - sold_total,
        charges=charges,
    )


def _units_in_orders(conn: psycopg.Connection, product_id: int) -> int:
    return conn.execute(
        "SELECT COALESCE(SUM(oi.quantity), 0) FROM order_items oi"
        " JOIN orders o ON o.id = oi.order_id"
        " WHERE oi.product_id = %s AND o.status <> 'payment_failed'",
        (product_id,),
    ).fetchone()[0]


def _charge_count(settings: Settings) -> int:
    # Counting charges goes straight to the payment service, around Toxiproxy.
    return len(httpx.get(f"{settings.payments_direct_url}/charges", timeout=10).json())
