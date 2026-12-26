"""Order events on the message broker (Redpanda, which speaks Kafka's protocol).

After an order is paid, the store publishes an `order_paid` event to the `orders` topic.
The worker reads that topic to keep the search index and the sales dashboard up to date.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = "orders"
PARTITIONS = 3

log = logging.getLogger("stockroom.events")


class EventPublisher:
    def __init__(self, bootstrap: str):
        self._producer = Producer(
            {"bootstrap.servers": bootstrap, "message.timeout.ms": 5000, "client.id": "store"}
        )

    def publish(self, event: dict[str, Any], key: str) -> bool:
        """Sends one event and waits for the broker to confirm it. Returns False if it didn't.

        The store has already committed the order to the database by now. If this send
        fails, the order exists but the event doesn't, and nothing tries again.
        """
        delivered: list[bool] = []

        def on_delivery(err, _msg):
            delivered.append(err is None)
            if err is not None:
                log.warning("event for order %s was not delivered: %s", event.get("order_id"), err)

        try:
            self._producer.produce(
                TOPIC, key=key.encode(), value=json.dumps(event).encode(), on_delivery=on_delivery
            )
            self._producer.flush(6)
        except (KafkaException, BufferError) as exc:
            log.warning("event for order %s was not sent: %s", event.get("order_id"), exc)
            return False
        return bool(delivered) and delivered[0]


def make_consumer(bootstrap: str, group: str, from_beginning: bool = False) -> Consumer:
    """A consumer in `group` for the orders topic.

    With from_beginning, its first assignment starts at the first event of every partition,
    whatever the group last committed. The worker uses that after a reseed, when the topic
    was deleted and created again and the old positions point past the new events.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    if not from_beginning:
        consumer.subscribe([TOPIC])
        return consumer

    first = [True]

    def on_assign(c: Consumer, partitions) -> None:
        # Only the first time: a later rebalance (a broker restart, say) must carry on from
        # the committed offsets, or every event would be counted again.
        if first[0]:
            first[0] = False
            for p in partitions:
                p.offset = OFFSET_BEGINNING
        c.assign(partitions)

    consumer.subscribe([TOPIC], on_assign=on_assign)
    return consumer


def reset_topic(bootstrap: str) -> None:
    """Deletes and recreates the orders topic, so a fresh seed starts with no events."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if TOPIC in admin.list_topics(timeout=10).topics:
        for future in admin.delete_topics([TOPIC], operation_timeout=10).values():
            future.result()
    # The broker can take a moment to forget a deleted topic.
    for _ in range(20):
        try:
            for future in admin.create_topics(
                [NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=1)]
            ).values():
                future.result()
            return
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
            time.sleep(0.5)
    raise RuntimeError("couldn't recreate the orders topic")


def delete_consumer_groups(bootstrap: str, groups: list[str]) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for future in admin.delete_consumer_groups(groups, request_timeout=10).values():
        try:
            future.result()
        except KafkaException:
            pass  # the group didn't exist yet
