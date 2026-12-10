"""The store: shop pages for shoppers, a dashboard for staff, and a JSON API."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from . import money
from .catalogue import CUSTOMERS
from .checkout import CheckoutError, place_order
from .config import Settings
from .db import make_pool
from .derived import SalesLedger, SearchIndex
from .events import EventPublisher
from .payments import PaymentsClient

log = logging.getLogger("stockroom.store")

TEMPLATES = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))
TEMPLATES.env.filters["money"] = money
DEFAULT_CUSTOMER = CUSTOMERS[0].email


class CheckoutItem(BaseModel):
    sku: str
    quantity: int = Field(default=1, ge=1)


class CheckoutRequest(BaseModel):
    customer: str
    items: list[CheckoutItem]


def create_store_app(settings: Settings) -> FastAPI:
    state: dict = {}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        state["primary"] = make_pool(settings.primary_dsn, name="primary")
        state["replica"] = make_pool(settings.replica_dsn, name="replica")
        state["payments"] = PaymentsClient(
            settings.payments_url,
            timeout_s=settings.payment_timeout_s,
            retries=settings.payment_retries,
            use_keys=settings.idempotency_keys,
        )
        state["events"] = EventPublisher(settings.kafka_bootstrap)
        state["search"] = SearchIndex(settings.data_path / "search.db")
        state["ledger"] = SalesLedger(settings.data_path / "analytics.db")
        log.info("store settings: %s", settings.describe())
        yield
        state["primary"].close()
        state["replica"].close()

    app = FastAPI(title="Stockroom", lifespan=lifespan)

    # -- helpers ------------------------------------------------------------

    def checkout(customer: str, items: list[tuple[str, int]]):
        return place_order(
            settings,
            state["primary"],
            customer,
            items,
            charge=state["payments"].charge,
            publish=state["events"].publish,
        )

    def products() -> list[dict]:
        with state["primary"].connection() as conn:
            rows = conn.execute(
                "SELECT p.sku, p.name, p.description, p.price_cents, p.stock,"
                " f.quantity, f.per_customer_limit,"
                " (SELECT COALESCE(SUM(oi.quantity), 0) FROM order_items oi"
                "   JOIN orders o ON o.id = oi.order_id"
                "   WHERE oi.product_id = p.id AND o.status <> 'payment_failed')"
                " FROM products p LEFT JOIN flash_sales f ON f.product_id = p.id ORDER BY p.id"
            ).fetchall()
        result = []
        for sku, name, desc, price, stock, sale_qty, limit, sold in rows:
            flash = sale_qty is not None
            result.append(
                {
                    "sku": sku,
                    "name": name,
                    "description": desc,
                    "price_cents": price,
                    "units_left": (sale_qty - sold) if flash else stock,
                    "flash_sale": flash,
                    "per_customer_limit": limit,
                }
            )
        return result

    def orders_for(customer: str) -> tuple[list[dict], str]:
        source = settings.my_orders_from
        with state[source].connection() as conn:
            rows = conn.execute(
                "SELECT o.id, o.status, o.total_cents, o.created_at,"
                " string_agg(oi.quantity || ' × ' || p.name, ', ' ORDER BY p.name)"
                " FROM orders o JOIN customers c ON c.id = o.customer_id"
                " JOIN order_items oi ON oi.order_id = o.id"
                " JOIN products p ON p.id = oi.product_id"
                " WHERE c.email = %s GROUP BY o.id ORDER BY o.id DESC",
                (customer,),
            ).fetchall()
        orders = [
            {
                "order_id": r[0],
                "status": r[1],
                "total_cents": r[2],
                "created_at": r[3].isoformat(timespec="seconds"),
                "summary": r[4],
            }
            for r in rows
        ]
        return orders, source

    def orders_table_totals() -> dict:
        with state["primary"].connection() as conn:
            orders, units, revenue = conn.execute(
                "SELECT COUNT(DISTINCT o.id), COALESCE(SUM(oi.quantity), 0),"
                " COALESCE(SUM(oi.quantity * oi.price_cents), 0)"
                " FROM orders o JOIN order_items oi ON oi.order_id = o.id WHERE o.status = 'paid'"
            ).fetchone()
        return {"orders": orders, "units": units, "revenue_cents": revenue}

    def current_customer(request: Request) -> str:
        return request.cookies.get("customer", DEFAULT_CUSTOMER)

    def page(request: Request, name: str, **context) -> HTMLResponse:
        return TEMPLATES.TemplateResponse(
            request,
            name,
            {"customers": CUSTOMERS, "customer": current_customer(request), **context},
        )

    # -- pages --------------------------------------------------------------

    @app.get("/", response_class=HTMLResponse)
    def shop(request: Request):
        return page(request, "shop.html", products=products())

    @app.get("/product/{sku}", response_class=HTMLResponse)
    def product(request: Request, sku: str, error: str | None = None):
        match = [p for p in products() if p["sku"] == sku]
        if not match:
            return page(request, "message.html", title="Not found", text=f"No product {sku}.")
        return page(request, "product.html", product=match[0], error=error)

    @app.post("/buy")
    def buy(request: Request, sku: str = Form(...), quantity: int = Form(1)):
        try:
            order = checkout(current_customer(request), [(sku, quantity)])
        except CheckoutError as exc:
            return RedirectResponse(
                f"/product/{quote(sku)}?error={quote(exc.reason)}", status_code=303
            )
        return RedirectResponse(f"/orders?placed={order.order_id}", status_code=303)

    @app.get("/orders", response_class=HTMLResponse)
    def my_orders(request: Request, placed: int | None = None):
        orders, source = orders_for(current_customer(request))
        return page(request, "orders.html", orders=orders, placed=placed, source=source)

    @app.get("/search", response_class=HTMLResponse)
    def search(request: Request, q: str = ""):
        return page(request, "search.html", q=q, results=state["search"].search(q) if q else [])

    @app.get("/dashboard", response_class=HTMLResponse)
    def dashboard(request: Request):
        return page(
            request,
            "dashboard.html",
            ledger=state["ledger"].totals(),
            orders_table=orders_table_totals(),
        )

    @app.get("/customer")
    def choose_customer(email: str, back: str = "/"):
        resp = RedirectResponse(back if back.startswith("/") else "/", status_code=303)
        resp.set_cookie("customer", email)
        return resp

    # -- API ----------------------------------------------------------------

    @app.get("/api/products")
    def api_products() -> list[dict]:
        return products()

    @app.post("/api/checkout")
    def api_checkout(req: CheckoutRequest) -> JSONResponse:
        try:
            order = checkout(req.customer, [(i.sku, i.quantity) for i in req.items])
        except CheckoutError as exc:
            return JSONResponse({"error": exc.reason}, status_code=exc.status)
        return JSONResponse(
            {
                "order_id": order.order_id,
                "status": order.status,
                "total_cents": order.total_cents,
                "charge_id": order.charge_id,
                "payment_attempts": order.payment_attempts,
                "transaction_attempts": order.transaction_attempts,
                "event_published": order.event_published,
                "items": [
                    {"sku": ln.sku, "quantity": ln.quantity, "units_left": ln.units_left}
                    for ln in order.lines
                ],
            },
            status_code=201,
        )

    @app.get("/api/orders")
    def api_orders(customer: str) -> dict:
        orders, source = orders_for(customer)
        return {"read_from": source, "orders": orders}

    @app.get("/api/search")
    def api_search(q: str) -> list[dict]:
        return state["search"].search(q)

    @app.get("/api/dashboard")
    def api_dashboard() -> dict:
        return {"dashboard": state["ledger"].totals(), "orders_table": orders_table_totals()}

    @app.get("/api/settings")
    def api_settings() -> dict:
        return settings.describe()

    return app
