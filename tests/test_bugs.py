"""Integration tests: each one reproduces a bug the course teaches, then shows the fix.

They need the Docker services (`make up`). They reseed the database, so don't run them in
the middle of a lesson you want to keep. Run them with `make test-integration`.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import httpx
import psycopg
import pytest

from stockroom.checkout import CheckoutError, place_order
from stockroom.config import Settings
from stockroom.db import make_pool, seed, set_replica_delay
from stockroom.faults import Faults
from stockroom.payments import ChargeResult, PaymentFailed, PaymentsClient

pytestmark = pytest.mark.integration

BASE = Settings.from_env({})


def _services_up() -> bool:
    try:
        psycopg.connect(BASE.primary_direct_dsn, connect_timeout=2).close()
        return True
    except psycopg.OperationalError:
        return False


if not _services_up():
    pytest.skip("Docker services aren't running (make up)", allow_module_level=True)


@pytest.fixture
def pool():
    seed(BASE)
    p = make_pool(BASE.primary_dsn, name="tests", max_size=40)
    yield p
    p.close()


def fake_charge(order_id: int, customer: str, amount_cents: int) -> ChargeResult:
    return ChargeResult(f"ch_test_{order_id}", 1)


def rush(settings: Settings, pool, sku: str, shoppers: list[str]) -> dict[str, int]:
    """All shoppers check out one unit of `sku` at the same moment."""
    start = threading.Barrier(len(shoppers))

    def one(email: str) -> str:
        start.wait()
        try:
            place_order(settings, pool, email, [(sku, 1)], charge=fake_charge)
            return "placed"
        except CheckoutError as exc:
            return type(exc).__name__

    with ThreadPoolExecutor(len(shoppers)) as ex:
        results = list(ex.map(one, shoppers))
    return {r: results.count(r) for r in set(results)}


def sold_and_stock(sku: str) -> tuple[int, int]:
    with psycopg.connect(BASE.primary_direct_dsn) as conn:
        return conn.execute(
            "SELECT COALESCE(SUM(oi.quantity), 0), p.stock FROM products p"
            " LEFT JOIN order_items oi ON oi.product_id = p.id WHERE p.sku = %s GROUP BY p.stock",
            (sku,),
        ).fetchone()


SHOPPERS = [f"shopper{n:03d}@example.com" for n in range(1, 31)]


# -- lost updates on a stock count ---------------------------------------------


def test_read_then_write_loses_updates(pool):
    # The striped blanket starts with 8 in stock. Twelve shoppers read "8" at once.
    settings = replace(BASE, checkout_pause_ms=200)
    rush(settings, pool, "BLANKET-STRIPE", SHOPPERS[:12])
    sold, stock = sold_and_stock("BLANKET-STRIPE")
    assert sold > 8, "expected the store to sell more blankets than it had"
    assert stock != 8 - sold, "expected the stock count to have lost some sales"


def test_atomic_update_keeps_the_count_right(pool):
    settings = replace(BASE, checkout_pause_ms=200, stock_update="atomic")
    results = rush(settings, pool, "BLANKET-STRIPE", SHOPPERS[:12])
    assert sold_and_stock("BLANKET-STRIPE") == (8, 0)
    assert results == {"placed": 8, "SoldOut": 4}


def test_repeatable_read_detects_the_lost_update(pool):
    settings = replace(
        BASE, checkout_pause_ms=200, isolation="repeatable-read", serialization_retries=20
    )
    rush(settings, pool, "BLANKET-STRIPE", SHOPPERS[:12])
    sold, stock = sold_and_stock("BLANKET-STRIPE")
    assert sold <= 8
    assert stock == 8 - sold


# -- write skew on the flash sale ---------------------------------------------


def test_flash_sale_oversells_under_snapshot_isolation(pool):
    # 20 parkas on offer, 30 shoppers. Each checkout counts the orders, sees parkas left,
    # and inserts a new order. Snapshot isolation doesn't stop that.
    settings = replace(BASE, checkout_pause_ms=200, isolation="repeatable-read")
    rush(settings, pool, "PARKA-NL", SHOPPERS)
    sold, _ = sold_and_stock("PARKA-NL")
    assert sold > 20


def test_serializable_stops_the_flash_sale_oversell(pool):
    settings = replace(
        BASE, checkout_pause_ms=200, isolation="serializable", serialization_retries=60
    )
    results = rush(settings, pool, "PARKA-NL", SHOPPERS)
    sold, _ = sold_and_stock("PARKA-NL")
    assert sold <= 20
    assert results.get("placed", 0) == sold


def test_same_customer_in_two_tabs_beats_the_limit(pool):
    # One parka per customer, but two checkouts at once both see "none bought yet".
    settings = replace(BASE, checkout_pause_ms=200)
    results = rush(settings, pool, "PARKA-NL", ["maya.tremblay@example.com"] * 2)
    assert results == {"placed": 2}


# -- replication lag ------------------------------------------------------------


def test_new_order_is_missing_from_a_replica_that_is_behind(pool):
    set_replica_delay(BASE, 2)
    try:
        time.sleep(0.5)  # let the replica pick up the setting
        order = place_order(
            BASE, pool, "noah.wilson@example.com", [("MUG-ENAMEL", 1)], charge=fake_charge
        )
        query = "SELECT count(*) FROM orders WHERE id = %s"
        with psycopg.connect(BASE.replica_direct_dsn) as replica:
            assert replica.execute(query, (order.order_id,)).fetchone()[0] == 0
        with psycopg.connect(BASE.primary_direct_dsn) as primary:
            assert primary.execute(query, (order.order_id,)).fetchone()[0] == 1
        time.sleep(3)
        with psycopg.connect(BASE.replica_direct_dsn) as replica:
            assert replica.execute(query, (order.order_id,)).fetchone()[0] == 1
    finally:
        set_replica_delay(BASE, 0)


# -- retries and idempotency keys ------------------------------------------------


@pytest.fixture
def payments_service():
    """The payment service on port 8001: the one `make run` started, or one started here."""
    try:
        httpx.get(f"{BASE.payments_direct_url}/health", timeout=1)
        yield
        return
    except httpx.TransportError:
        pass
    import uvicorn

    from stockroom.payments import create_payments_app

    server = uvicorn.Server(
        uvicorn.Config(
            create_payments_app(BASE.data_path), host="0.0.0.0", port=8001, log_level="warning"
        )
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(50):
        if server.started:
            break
        time.sleep(0.1)
    yield
    server.should_exit = True
    thread.join(5)


def charges_for(order_id: int) -> int:
    resp = httpx.get(
        f"{BASE.payments_direct_url}/charges", params={"order_id": order_id}, timeout=5
    )
    return len(resp.json())


@pytest.mark.parametrize(("use_keys", "expected_charges"), [(False, 2), (True, 1)])
def test_retry_after_timeout(payments_service, use_keys, expected_charges):
    faults = Faults(BASE.toxiproxy_url)
    faults.add_latency("payments", 1500)  # every answer arrives after the client gave up
    order_id = 900_000_000 + time.time_ns() % 10_000_000  # new each run, so old charges don't count
    client = PaymentsClient(BASE.payments_url, timeout_s=1.0, retries=1, use_keys=use_keys)
    try:
        with pytest.raises(PaymentFailed):
            client.charge(order_id, "sofia.rossi@example.com", 18900)
        time.sleep(2)  # let the slow answers finish
        assert charges_for(order_id) == expected_charges
    finally:
        faults.reset()
