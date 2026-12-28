"""Kafka clients configured for at-least-once delivery."""

from __future__ import annotations

import json
import logging
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer

from common import config

logger = logging.getLogger(__name__)


def make_consumer(group_id: str) -> Consumer:
    """Offsets are committed by the caller, only after a message is handled."""
    return Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
            "max.poll.interval.ms": 300000,
        }
    )


def check_topics(consumer: Consumer, topics: list[str]) -> None:
    """Raise unless the broker is reachable and every topic exists."""
    existing = consumer.list_topics(timeout=5).topics
    if missing := [topic for topic in topics if topic not in existing]:
        raise RuntimeError(f"missing topics: {', '.join(missing)}")


def make_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 5,
            "delivery.timeout.ms": 30000,
        }
    )


def check_error(message: Message) -> None:
    """Raise on fatal consumer errors; librdkafka recovers from the rest."""
    error = message.error()
    if error is None:
        return
    if error.fatal() or error.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED:
        raise KafkaException(error)
    logger.warning("Kafka consumer error (will retry): %s", error)


# The group rebalanced between processing a message and committing it.
REBALANCE_ERRORS = {
    KafkaError.ILLEGAL_GENERATION,
    KafkaError.REBALANCE_IN_PROGRESS,
    KafkaError.UNKNOWN_MEMBER_ID,
    KafkaError._ASSIGNMENT_LOST,
    KafkaError._STATE,
}


def commit(consumer: Consumer, message: Message | None = None) -> None:
    """Commit one message, or everything consumed so far.

    Losing a commit to a rebalance is harmless: the new partition owner handles
    the message again, and processing is idempotent. The consumer rejoins the
    group on its next poll.
    """
    try:
        if message is None:
            consumer.commit(asynchronous=False)
        else:
            consumer.commit(message=message, asynchronous=False)
    except KafkaException as exc:
        if exc.args[0].code() not in REBALANCE_ERRORS:
            raise
        logger.warning("Commit skipped because the group is rebalancing: %s", exc.args[0])


def publish(
    producer: Producer,
    topic: str,
    key: str | bytes | None,
    value: bytes | dict[str, Any],
    headers: dict[str, str] | None = None,
) -> None:
    """Send one message and block until the broker acknowledges it."""
    errors: list[KafkaError] = []

    def on_delivery(error: KafkaError | None, _message: Message) -> None:
        if error is not None:
            errors.append(error)

    producer.produce(
        topic,
        key=key,
        value=json.dumps(value).encode() if isinstance(value, dict) else value,
        headers=[(name, text.encode()) for name, text in (headers or {}).items()],
        on_delivery=on_delivery,
    )
    remaining = producer.flush(35)
    if errors:
        raise KafkaException(errors[0])
    if remaining:
        raise KafkaException(KafkaError(KafkaError._MSG_TIMED_OUT))


def send_to_dlq(producer: Producer, message: Message, error: Exception, service: str) -> None:
    """Park the original bytes with enough context to diagnose and replay them."""
    publish(
        producer,
        config.DLQ_TOPIC,
        message.key(),
        message.value() or b"",
        {
            "error": f"{type(error).__name__}: {error}"[:500],
            "service": service,
            "source_topic": message.topic(),
            "source_partition": str(message.partition()),
            "source_offset": str(message.offset()),
        },
    )
