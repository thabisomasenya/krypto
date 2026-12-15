"""Thin wrapper over confluent-kafka with safe producer defaults."""

from __future__ import annotations

import logging
from collections import Counter

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .models import PriceTick

log = logging.getLogger(__name__)


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str):
        self.topic = topic
        self.sent = Counter()
        self.failed = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": "crypto-price-producer",
                "enable.idempotence": True,  # no duplicates on retry; implies acks=all
                "compression.type": "lz4",
                "linger.ms": 50,
            }
        )
        self._admin = AdminClient({"bootstrap.servers": bootstrap})

    def ensure_topic(self, partitions: int, retention_ms: int = 7 * 24 * 3600 * 1000) -> None:
        if self.topic in self._admin.list_topics(timeout=15).topics:
            return
        futures = self._admin.create_topics(
            [
                NewTopic(
                    self.topic,
                    num_partitions=partitions,
                    replication_factor=1,
                    config={"retention.ms": str(retention_ms)},
                )
            ]
        )
        try:
            futures[self.topic].result()
            log.info("Created topic %s with %d partitions", self.topic, partitions)
        except KafkaException as exc:  # another instance won the race
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            log.error("Delivery failed for %s: %s", msg.key(), err)

    def send(self, tick: PriceTick) -> None:
        while True:
            try:
                self._producer.produce(self.topic, key=tick.key, value=tick.to_json(), on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: let it drain
                self._producer.poll(0.5)
        self._producer.poll(0)
        self.sent[tick.source] += 1

    def flush(self, timeout: float = 10) -> int:
        return self._producer.flush(timeout)
