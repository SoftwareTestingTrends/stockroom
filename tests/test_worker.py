"""Integration test for the worker itself (not one of the course's deliberate bugs).

Needs the Docker services (`make up`). It reseeds the database and the orders topic, like the
other integration tests. It uses its own consumer group and data folder, so a worker you have
running doesn't share its events.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import replace

import psycopg
import pytest

from stockroom.cli import cmd_seed
from stockroom.config import Settings
from stockroom.derived import SalesLedger
from stockroom.events import EventPublisher
from stockroom.worker import consume

pytestmark = pytest.mark.integration

BASE = Settings.from_env({})

try:
    psycopg.connect(BASE.primary_direct_dsn, connect_timeout=2).close()
except psycopg.OperationalError:
    pytest.skip("Docker services aren't running (make up)", allow_module_level=True)


def paid_event(order_id: int) -> dict:
    return {
        "type": "order_paid",
        "order_id": order_id,
        "customer": "maya.tremblay@example.com",
        "total_cents": 34900,
        "paid_at": "2026-12-25T12:00:00.000+00:00",
        "items": [
            {
                "sku": "PARKA-NL",
                "name": "Northern Lights Parka",
                "quantity": 1,
                "price_cents": 34900,
                "units_left": 19,
            }
        ],
    }


def wait_for(check, timeout: float = 20.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if check():
            return True
        time.sleep(0.25)
    return check()


def test_running_worker_counts_the_first_order_after_a_reseed(tmp_path):
    """Seeding while `make run` is running used to leave the worker past the new events."""
    settings = replace(BASE, data_dir=str(tmp_path))
    group = f"test-dashboard-{uuid.uuid4().hex[:8]}"
    ledger = SalesLedger(tmp_path / "analytics.db")
    publisher = EventPublisher(settings.kafka_bootstrap)

    cmd_seed(settings, None)
    stop = threading.Event()
    worker = threading.Thread(
        target=consume, args=(settings, "analytics", stop, group), daemon=True
    )
    worker.start()
    try:
        # Same key both times, so both events land on the same partition at offset 0.
        assert publisher.publish(paid_event(1), key="1")
        assert wait_for(lambda: ledger.totals()["orders"] == 1), "first sale never counted"

        cmd_seed(settings, None)
        assert ledger.totals()["orders"] == 0

        assert publisher.publish(paid_event(1), key="1")
        assert wait_for(lambda: ledger.totals()["orders"] == 1), (
            "the running worker missed the first order after the reseed"
        )
        time.sleep(2)  # and it isn't counted twice
        assert ledger.totals()["orders"] == 1
        assert ledger.totals()["units"] == 1
    finally:
        stop.set()
        worker.join(10)
