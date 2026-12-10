"""Data derived from the orders: the search index and the sales dashboard.

Both are separate stores (SQLite files), built from the system of record and kept up to
date by the worker from order events. If an event is lost or read twice, they drift from
the orders table, and the dashboard page shows both numbers side by side.
"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path


class SearchIndex:
    """A full-text index of the products, with how many units each has left."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._lock = threading.Lock()
        self._db.execute(
            "CREATE VIRTUAL TABLE IF NOT EXISTS products USING fts5("
            " sku UNINDEXED, name, description, price_cents UNINDEXED, units_left UNINDEXED)"
        )
        self._db.commit()

    def rebuild(self, products: list[dict]) -> int:
        """Replaces the whole index with the given products (a batch rebuild)."""
        with self._lock:
            self._db.execute("DELETE FROM products")
            self._db.executemany(
                "INSERT INTO products (sku, name, description, price_cents, units_left)"
                " VALUES (:sku, :name, :description, :price_cents, :units_left)",
                products,
            )
            self._db.commit()
        return len(products)

    def set_units_left(self, sku: str, units_left: int) -> None:
        with self._lock:
            self._db.execute("UPDATE products SET units_left = ? WHERE sku = ?", (units_left, sku))
            self._db.commit()

    def search(self, query: str, limit: int = 20) -> list[dict]:
        words = [w for w in "".join(c if c.isalnum() else " " for c in query).split() if w]
        if not words:
            return []
        # Each word must appear; a trailing * matches words that start with it ("park" -> parka).
        match = " AND ".join(f'"{w}"*' for w in words)
        with self._lock:
            rows = self._db.execute(
                "SELECT sku, name, description, price_cents, units_left FROM products"
                " WHERE products MATCH ? ORDER BY rank LIMIT ?",
                (match, limit),
            ).fetchall()
        keys = ("sku", "name", "description", "price_cents", "units_left")
        return [dict(zip(keys, r, strict=True)) for r in rows]


class SalesLedger:
    """The sales dashboard's own copy of what was sold: one row per order line received."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._lock = threading.Lock()
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS sales ("
            " order_id INTEGER NOT NULL, sku TEXT NOT NULL, name TEXT NOT NULL,"
            " quantity INTEGER NOT NULL, revenue_cents INTEGER NOT NULL,"
            " paid_at TEXT NOT NULL, received_at TEXT NOT NULL)"
        )
        self._db.commit()

    def record(self, event: dict, received_at: str) -> int:
        """Adds a row per item in an order_paid event. A repeated event is added again."""
        rows = [
            (
                event["order_id"],
                item["sku"],
                item["name"],
                item["quantity"],
                item["quantity"] * item["price_cents"],
                event["paid_at"],
                received_at,
            )
            for item in event["items"]
        ]
        with self._lock:
            self._db.executemany("INSERT INTO sales VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
            self._db.commit()
        return len(rows)

    def totals(self) -> dict:
        with self._lock:
            orders, units, revenue = self._db.execute(
                "SELECT COUNT(DISTINCT order_id), COALESCE(SUM(quantity), 0),"
                " COALESCE(SUM(revenue_cents), 0) FROM sales"
            ).fetchone()
            by_product = self._db.execute(
                "SELECT sku, name, SUM(quantity), SUM(revenue_cents) FROM sales"
                " GROUP BY sku, name ORDER BY SUM(revenue_cents) DESC"
            ).fetchall()
        return {
            "orders": orders,
            "units": units,
            "revenue_cents": revenue,
            "by_product": [
                {"sku": s, "name": n, "units": u, "revenue_cents": r} for s, n, u, r in by_product
            ],
        }

    def clear(self) -> None:
        with self._lock:
            self._db.execute("DELETE FROM sales")
            self._db.commit()
