"""Unit tests: no Docker, no network."""

from __future__ import annotations

import httpx
import pytest
from fastapi.testclient import TestClient

from stockroom import money
from stockroom.checkout import Line, Order, order_paid_event
from stockroom.config import Settings
from stockroom.derived import SalesLedger, SearchIndex
from stockroom.payments import (
    ChargeBook,
    ChargeRequest,
    PaymentFailed,
    PaymentsClient,
    create_payments_app,
)

# -- money and settings -------------------------------------------------------


@pytest.mark.parametrize(
    ("cents", "text"),
    [(34900, "$349.00"), (2750, "$27.50"), (123456789, "$1,234,567.89"), (-500, "-$5.00")],
)
def test_money_formats_canadian_dollars(cents, text):
    assert money(cents) == text


def test_defaults_reproduce_the_bugs():
    s = Settings.from_env({})
    assert s.stock_update == "read-then-write"
    assert s.isolation == "read-committed"
    assert s.idempotency_keys is False
    assert s.my_orders_from == "replica"


def test_settings_come_from_environment_variables():
    s = Settings.from_env(
        {
            "STOCKROOM_ISOLATION": "serializable",
            "STOCKROOM_CHECKOUT_PAUSE_MS": "150",
            "STOCKROOM_IDEMPOTENCY_KEYS": "on",
            "STOCKROOM_PAYMENT_TIMEOUT_S": "0.5",
        }
    )
    assert (s.isolation, s.checkout_pause_ms, s.idempotency_keys, s.payment_timeout_s) == (
        "serializable",
        150,
        True,
        0.5,
    )


@pytest.mark.parametrize(
    ("key", "value"),
    [("STOCKROOM_ISOLATION", "snapshot"), ("STOCKROOM_IDEMPOTENCY_KEYS", "maybe")],
)
def test_bad_settings_are_refused(key, value):
    with pytest.raises(ValueError):
        Settings.from_env({key: value})


# -- the payment service ------------------------------------------------------


def test_same_idempotency_key_charges_once(tmp_path):
    book = ChargeBook(tmp_path / "payments.db")
    req = ChargeRequest(order_id=7, customer="liam.chen@example.com", amount_cents=7550)
    first, created_first = book.charge(req, "order-7")
    second, created_second = book.charge(req, "order-7")
    assert created_first and not created_second
    assert first["id"] == second["id"]
    assert len(book.list(7)) == 1


def test_no_idempotency_key_charges_every_time(tmp_path):
    book = ChargeBook(tmp_path / "payments.db")
    req = ChargeRequest(order_id=7, customer="liam.chen@example.com", amount_cents=7550)
    book.charge(req, None)
    book.charge(req, None)
    assert len(book.list(7)) == 2


def test_payments_api_replays_a_known_key(tmp_path):
    client = TestClient(create_payments_app(tmp_path))
    body = {"order_id": 3, "customer": "maya.tremblay@example.com", "amount_cents": 2400}
    first = client.post("/charges", json=body, headers={"Idempotency-Key": "order-3"})
    second = client.post("/charges", json=body, headers={"Idempotency-Key": "order-3"})
    assert (first.status_code, second.status_code) == (201, 200)
    assert second.json()["replayed"] is True
    assert len(client.get("/charges", params={"order_id": 3}).json()) == 1


def test_client_retries_after_a_timeout(monkeypatch):
    calls = []

    def fake_post(url, json, headers, timeout):
        calls.append(headers)
        if len(calls) == 1:
            raise httpx.ReadTimeout("slow")
        return httpx.Response(201, json={"id": "ch_x"})

    monkeypatch.setattr(httpx, "post", fake_post)
    result = PaymentsClient("http://payments", timeout_s=1, retries=1, use_keys=True).charge(
        9, "a", 100
    )
    assert result.attempts == 2
    assert calls == [{"Idempotency-Key": "order-9"}] * 2


def test_client_gives_up_after_its_retries(monkeypatch):
    def always_slow(url, json, headers, timeout):
        raise httpx.ReadTimeout("slow")

    monkeypatch.setattr(httpx, "post", always_slow)
    with pytest.raises(PaymentFailed):
        PaymentsClient("http://payments", timeout_s=1, retries=2, use_keys=False).charge(
            9, "a", 100
        )


# -- derived data -------------------------------------------------------------


def _event(order_id=1, sku="TOQUE-RED", quantity=2, units_left=118):
    order = Order(
        order_id,
        "liam.chen@example.com",
        "paid",
        quantity * 2400,
        [Line(sku, "Red Knit Toque", 2, quantity, 2400, units_left)],
        paid_at="2026-12-10T14:05:26.000+00:00",
    )
    return order_paid_event(order)


def test_order_paid_event_carries_what_the_worker_needs():
    event = _event()
    assert event["type"] == "order_paid"
    assert event["items"][0] == {
        "sku": "TOQUE-RED",
        "name": "Red Knit Toque",
        "quantity": 2,
        "price_cents": 2400,
        "units_left": 118,
    }


def test_search_finds_words_and_word_starts(tmp_path):
    index = SearchIndex(tmp_path / "search.db")
    index.rebuild(
        [
            {
                "sku": "PARKA-NL",
                "name": "Northern Lights Parka",
                "description": "Down-filled.",
                "price_cents": 34900,
                "units_left": 20,
            },
            {
                "sku": "TOQUE-RED",
                "name": "Red Knit Toque",
                "description": "Wool blend.",
                "price_cents": 2400,
                "units_left": 120,
            },
        ]
    )
    assert [r["sku"] for r in index.search("park")] == ["PARKA-NL"]
    assert [r["sku"] for r in index.search("wool")] == ["TOQUE-RED"]
    assert index.search("  ") == []


def test_search_units_left_change_with_events(tmp_path):
    index = SearchIndex(tmp_path / "search.db")
    index.rebuild(
        [
            {
                "sku": "PARKA-NL",
                "name": "Northern Lights Parka",
                "description": "",
                "price_cents": 34900,
                "units_left": 1,
            }
        ]
    )
    index.set_units_left("PARKA-NL", 0)
    assert index.search("parka")[0]["units_left"] == 0


def test_ledger_counts_a_repeated_event_twice(tmp_path):
    ledger = SalesLedger(tmp_path / "analytics.db")
    event = _event()
    ledger.record(event, received_at="2026-12-10T14:05:27Z")
    ledger.record(event, received_at="2026-12-10T14:05:28Z")
    totals = ledger.totals()
    assert totals["orders"] == 1
    assert totals["units"] == 4  # the same two toques, counted twice
