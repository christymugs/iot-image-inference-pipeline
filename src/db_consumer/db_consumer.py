"""Joins raw images and predictions into one MongoDB document per image.

Both topics are written as upserts keyed on the image ID, and each touches only
its own fields. The two halves can arrive in either order, and redelivered
messages have no further effect.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, Message, Producer
from prometheus_client import Counter, Histogram
from pymongo import MongoClient, UpdateOne
from pymongo.collection import Collection
from pymongo.errors import PyMongoError

from common import config
from common.kafka import (
    check_error,
    check_topics,
    commit,
    make_consumer,
    make_producer,
    send_to_dlq,
)
from common.messages import InvalidMessage, decode_image, decode_result, image_bytes
from common.runtime import Health, configure_logging, serve_health, stop_on_signal, wait_until_ready

logger = logging.getLogger("db_consumer")

WRITTEN = Counter(
    "db_messages_total", "Messages handled by topic and outcome", ["topic", "outcome"]
)
WRITE_SECONDS = Histogram("db_bulk_write_seconds", "Duration of successful bulk writes")


def image_upsert(message: dict[str, Any]) -> UpdateOne:
    fields = {
        "ground_truth": message.get("GroundTruth"),
        "image": image_bytes(message),
        "sent_at": message.get("SentAt"),
    }
    return UpdateOne({"_id": message["ID"]}, {"$set": fields}, upsert=True)


def result_upsert(message: dict[str, Any]) -> UpdateOne:
    fields = {
        "inference": message["inferred_value"],
        "confidence": message.get("confidence"),
        "model_version": message.get("model_version"),
    }
    return UpdateOne({"_id": message["ID"]}, {"$set": fields}, upsert=True)


def to_operation(message: Message) -> UpdateOne:
    if message.topic() == config.IMAGES_TOPIC:
        return image_upsert(decode_image(message.value()))
    return result_upsert(decode_result(message.value()))


def write_with_retry(
    collection: Collection,
    operations: list[UpdateOne],
    max_attempts: int = 6,
    backoff: float = 0.5,
    sleep: Callable[[float], Any] = time.sleep,
) -> None:
    """Retrying the whole batch is safe because every operation is idempotent."""
    for attempt in range(1, max_attempts + 1):
        try:
            with WRITE_SECONDS.time():
                collection.bulk_write(operations, ordered=False)
            return
        except PyMongoError as exc:
            if attempt == max_attempts:
                raise
            logger.warning("MongoDB write attempt %d failed: %s", attempt, exc)
            sleep(min(backoff * 2 ** (attempt - 1), 10))


def process_batch(messages: list[Message], collection: Collection, producer: Producer) -> None:
    operations = []
    for message in messages:
        if message.error():
            check_error(message)
            continue
        try:
            operations.append(to_operation(message))
            WRITTEN.labels(message.topic(), "ok").inc()
        except InvalidMessage as exc:
            WRITTEN.labels(message.topic(), "invalid").inc()
            # The inference consumer already dead-letters images it cannot read.
            if message.topic() == config.RESULTS_TOPIC:
                send_to_dlq(producer, message, exc, "db_consumer")
            else:
                logger.warning("Skipping invalid image message: %s", exc)
    if operations:
        write_with_retry(collection, operations)


def run(
    consumer: Consumer,
    producer: Producer,
    collection: Collection,
    health: Health,
    stop: threading.Event,
    batch_size: int,
) -> None:
    while not stop.is_set():
        health.beat()
        messages = consumer.consume(batch_size, timeout=0.5)
        if not messages:
            continue
        process_batch(messages, collection, producer)
        if any(not message.error() for message in messages):
            commit(consumer)


def main() -> None:
    configure_logging()
    stop = stop_on_signal()
    health = Health(max_silence_seconds=120)
    serve_health(health, config.METRICS_PORT)

    mongo: MongoClient = MongoClient(
        config.required("MONGO_URI"),
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
    )
    collection = mongo[config.env("MONGO_DATABASE", "iot")][
        config.env("MONGO_COLLECTION", "images")
    ]
    producer = make_producer()
    consumer = make_consumer(config.env("CONSUMER_GROUP", "db-writers"))
    try:
        # A cheap query proves both connectivity and authorization.
        wait_until_ready("MongoDB", lambda: collection.find_one({}, {"_id": 1}), health, stop)
        topics = [config.IMAGES_TOPIC, config.RESULTS_TOPIC, config.DLQ_TOPIC]
        wait_until_ready("Kafka", lambda: check_topics(consumer, topics), health, stop)
        consumer.subscribe([config.IMAGES_TOPIC, config.RESULTS_TOPIC])
        health.ready = True
        logger.info("Consuming %s and %s", config.IMAGES_TOPIC, config.RESULTS_TOPIC)
        run(consumer, producer, collection, health, stop, config.env("BATCH_SIZE", 100, int))
    finally:
        health.ready = False
        consumer.close()
        mongo.close()
        logger.info("Stopped")


if __name__ == "__main__":
    main()
