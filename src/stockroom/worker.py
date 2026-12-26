"""The worker: reads order events and updates the data derived from orders.

It runs two consumers, each in its own consumer group, so each one reads every event:
  search-index     updates how many units the search results say are left
  sales-dashboard  adds each sale to the dashboard's ledger
"""

from __future__ import annotations

import json
import logging
import threading
import uuid
from pathlib import Path

from .checkout import now_iso
from .config import Settings
from .derived import SalesLedger, SearchIndex
from .events import make_consumer

log = logging.getLogger("stockroom.worker")

GROUPS = {"search": "search-index", "analytics": "sales-dashboard"}

# `stockroom seed` deletes and recreates the orders topic. A worker that keeps running
# through that would carry on from its old positions, which point past the new events, and
# miss the first orders of the new sale. So seed writes a fresh id to this file, and a running
# consumer that sees the id change starts again from the first event of the new topic.
SEED_ID_FILE = "seed-id"


def mark_seeded(data: Path) -> None:
    data.mkdir(parents=True, exist_ok=True)
    (data / SEED_ID_FILE).write_text(uuid.uuid4().hex)


def seed_id(data: Path) -> str:
    try:
        return (data / SEED_ID_FILE).read_text()
    except FileNotFoundError:
        return ""


def handle_search(index: SearchIndex, event: dict) -> None:
    for item in event["items"]:
        index.set_units_left(item["sku"], item["units_left"])


def handle_analytics(ledger: SalesLedger, event: dict) -> None:
    ledger.record(event, received_at=now_iso())


def consume(settings: Settings, role: str, stop: threading.Event, group: str | None = None) -> None:
    data = settings.data_path
    if role == "search":
        index = SearchIndex(data / "search.db")

        def handle(event: dict) -> None:
            handle_search(index, event)
    else:
        ledger = SalesLedger(data / "analytics.db")

        def handle(event: dict) -> None:
            handle_analytics(ledger, event)

    group = group or GROUPS[role]
    seen = seed_id(data)
    consumer = make_consumer(settings.kafka_bootstrap, group)
    log.info("%s consumer started (group %s)", role, group)
    try:
        while not stop.is_set():
            msg = consumer.poll(0.5)
            if seed_id(data) != seen:
                # Reseeded: drop whatever this poll returned, and read the new topic from its start.
                seen = seed_id(data)
                consumer.close()
                consumer = make_consumer(settings.kafka_bootstrap, group, from_beginning=True)
                log.info(
                    "%s consumer: store was reseeded, reading the new events from the start", role
                )
                continue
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
