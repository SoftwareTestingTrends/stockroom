"""The worker: reads order events and updates the data derived from orders.

It runs two consumers, each in its own consumer group, so each one reads every event:
  search-index     updates how many units the search results say are left
  sales-dashboard  adds each sale to the dashboard's ledger
"""

from __future__ import annotations

import json
import logging
import threading

from .checkout import now_iso
from .config import Settings
from .derived import SalesLedger, SearchIndex
from .events import make_consumer

log = logging.getLogger("stockroom.worker")

GROUPS = {"search": "search-index", "analytics": "sales-dashboard"}


def handle_search(index: SearchIndex, event: dict) -> None:
    for item in event["items"]:
        index.set_units_left(item["sku"], item["units_left"])


def handle_analytics(ledger: SalesLedger, event: dict) -> None:
    ledger.record(event, received_at=now_iso())


def consume(settings: Settings, role: str, stop: threading.Event) -> None:
    data = settings.data_path
    if role == "search":
        index = SearchIndex(data / "search.db")

        def handle(event: dict) -> None:
            handle_search(index, event)
    else:
        ledger = SalesLedger(data / "analytics.db")

        def handle(event: dict) -> None:
            handle_analytics(ledger, event)

    consumer = make_consumer(settings.kafka_bootstrap, GROUPS[role])
    log.info("%s consumer started (group %s)", role, GROUPS[role])
    try:
        while not stop.is_set():
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                log.warning("%s consumer: %s", role, msg.error())
                continue
            event = json.loads(msg.value())
            if event.get("type") == "order_paid":
                handle(event)
                log.info(
                    "%s: order %s (partition %s, offset %s)",
                    role,
                    event["order_id"],
                    msg.partition(),
                    msg.offset(),
                )
    finally:
        consumer.close()


def run(settings: Settings, roles: list[str]) -> None:
    stop = threading.Event()
    threads = [
        threading.Thread(target=consume, args=(settings, role, stop), name=role, daemon=True)
        for role in roles
    ]
    for t in threads:
        t.start()
    try:
        while any(t.is_alive() for t in threads):
            for t in threads:
                t.join(0.5)
    except KeyboardInterrupt:
        stop.set()
        for t in threads:
            t.join(5)
