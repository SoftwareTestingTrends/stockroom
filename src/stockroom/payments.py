"""The payment service, and the store's client for it.

The service stands in for a card payment provider. It's a separate program with its own
database (a SQLite file), reached over the network, so the store can't see inside it.
Like real providers, it accepts an Idempotency-Key header: a second request with the same
key returns the first charge instead of charging again.
"""

from __future__ import annotations

import sqlite3
import threading
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# The service
# ---------------------------------------------------------------------------


class ChargeRequest(BaseModel):
    order_id: int
    customer: str
    amount_cents: int = Field(gt=0)


class ChargeBook:
    """Every charge the service has made, kept in a SQLite file."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._lock = threading.Lock()
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS charges ("
            " id TEXT PRIMARY KEY, order_id INTEGER NOT NULL, customer TEXT NOT NULL,"
            " amount_cents INTEGER NOT NULL, idempotency_key TEXT UNIQUE,"
            " created_at TEXT NOT NULL)"
        )
        self._db.commit()

    def charge(self, req: ChargeRequest, key: str | None) -> tuple[dict, bool]:
        """Returns (charge, created). created is False when the key was seen before."""
        with self._lock:
            if key:
                row = self._db.execute(
                    "SELECT * FROM charges WHERE idempotency_key = ?", (key,)
                ).fetchone()
                if row:
                    return self._as_dict(row), False
            row = (
                f"ch_{uuid.uuid4().hex[:12]}",
                req.order_id,
                req.customer,
                req.amount_cents,
                key,
                datetime.now(UTC).isoformat(timespec="milliseconds"),
            )
            self._db.execute("INSERT INTO charges VALUES (?, ?, ?, ?, ?, ?)", row)
            self._db.commit()
            return self._as_dict(row), True

    def list(self, order_id: int | None = None) -> list[dict]:
        with self._lock:
            if order_id is None:
                rows = self._db.execute("SELECT * FROM charges ORDER BY created_at").fetchall()
            else:
                rows = self._db.execute(
                    "SELECT * FROM charges WHERE order_id = ? ORDER BY created_at", (order_id,)
                ).fetchall()
        return [self._as_dict(r) for r in rows]

    def clear(self) -> None:
        with self._lock:
            self._db.execute("DELETE FROM charges")
            self._db.commit()

    @staticmethod
    def _as_dict(row: tuple) -> dict:
        keys = ("id", "order_id", "customer", "amount_cents", "idempotency_key", "created_at")
        return dict(zip(keys, row, strict=True))


def create_payments_app(data_dir: Path) -> FastAPI:
    book = ChargeBook(data_dir / "payments.db")
    app = FastAPI(title="Stockroom payments")

    @app.get("/health")
    def health() -> dict:
        return {"ok": True}

    @app.post("/charges")
    def create_charge(
        req: ChargeRequest, idempotency_key: str | None = Header(default=None)
    ) -> JSONResponse:
        charge, created = book.charge(req, idempotency_key)
        return JSONResponse(
            {**charge, "replayed": not created}, status_code=201 if created else 200
        )

    @app.get("/charges")
    def list_charges(order_id: int | None = None) -> list[dict]:
        return book.list(order_id)

    @app.delete("/charges")
    def clear_charges() -> dict:
        book.clear()
        return {"cleared": True}

    return app


# ---------------------------------------------------------------------------
# The store's client
# ---------------------------------------------------------------------------


class PaymentFailed(Exception):
    """No attempt got an answer from the payment service, or it refused the charge."""


@dataclass
class ChargeResult:
    charge_id: str
    attempts: int


class PaymentsClient:
    def __init__(self, base_url: str, *, timeout_s: float, retries: int, use_keys: bool):
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self.retries = retries
        self.use_keys = use_keys

    def charge(self, order_id: int, customer: str, amount_cents: int) -> ChargeResult:
        """Asks the payment service to charge the shopper, retrying after a timeout.

        A timeout doesn't say whether the charge happened. Without an idempotency key, a
        retry after a timeout can charge the shopper a second time.
        """
        headers = {"Idempotency-Key": f"order-{order_id}"} if self.use_keys else {}
        body = {"order_id": order_id, "customer": customer, "amount_cents": amount_cents}
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 2):
            try:
                resp = httpx.post(
                    f"{self.base_url}/charges", json=body, headers=headers, timeout=self.timeout_s
                )
            except httpx.TransportError as exc:  # timeouts and dropped connections
                last_error = exc
                continue
            if resp.status_code in (200, 201):
                return ChargeResult(resp.json()["id"], attempt)
            raise PaymentFailed(f"payment service answered {resp.status_code}: {resp.text[:200]}")
        raise PaymentFailed(f"no answer after {self.retries + 1} attempts: {last_error!r}")
