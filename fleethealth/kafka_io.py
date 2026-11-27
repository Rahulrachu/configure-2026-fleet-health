"""Thin, robust wrappers around confluent-kafka used by every service."""
from __future__ import annotations

import json
import logging
import time
from typing import Iterable

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from . import config

log = logging.getLogger("fleethealth.kafka")


def ensure_topics(topics: Iterable[str], partitions: int = 3, replication: int = 1, timeout: float = 15.0) -> None:
    """Create topics if missing. On Condense, topics are usually pre-created in
    Kafka Management -> Kafka Topics; missing permissions are logged, not fatal."""
    try:
        admin = AdminClient(config.kafka_config())
        existing = set(admin.list_topics(timeout=timeout).topics)
        missing = [t for t in topics if t not in existing]
        if not missing:
            log.info("topics present: %s", ", ".join(topics))
            return
        futures = admin.create_topics([NewTopic(t, partitions, replication) for t in missing])
        for t, f in futures.items():
            try:
                f.result()
                log.info("created topic %s", t)
            except KafkaException as e:  # already exists / not authorised
                log.warning("topic %s: %s", t, e)
    except Exception as e:  # pragma: no cover - network dependent
        log.warning("ensure_topics skipped: %s", e)


def make_producer() -> Producer:
    return Producer(
        config.kafka_config(
            **{
                "linger.ms": 5,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
            }
        )
    )


def make_consumer(group_id: str, topics: list[str], offset_reset: str = "latest") -> Consumer:
    c = Consumer(
        config.kafka_config(
            **{
                "group.id": group_id,
                "auto.offset.reset": offset_reset,
                "enable.auto.commit": True,
                "session.timeout.ms": 10000,
                "fetch.wait.max.ms": 50,  # low-latency streaming even when traffic is sparse
            }
        )
    )
    c.subscribe(topics)
    return c


def produce_json(producer: Producer, topic: str, key: str, value: dict) -> None:
    payload = json.dumps(value, separators=(",", ":")).encode()
    while True:
        try:
            producer.produce(topic, key=key.encode(), value=payload)
            break
        except BufferError:  # local queue full: let it drain
            producer.poll(0.1)
    producer.poll(0)


def now_ms() -> int:
    return int(time.time() * 1000)
