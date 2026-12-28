"""Reads images from Kafka, calls the ML server and publishes predictions.

An offset is committed only after the prediction, or a dead-letter record, has
been acknowledged by Kafka. A worker that dies mid-message therefore causes a
redelivery, never a lost image.
"""

from __future__ import annotations

import logging
import random
import socket
import threading
import time
from collections.abc import Callable
from typing import Any

import requests
from confluent_kafka import Consumer, Message, Producer
from prometheus_client import Counter, Histogram

from common import config
from common.kafka import (
    check_error,
    check_topics,
    commit,
    make_consumer,
    make_producer,
    publish,
    send_to_dlq,
)
from common.messages import InvalidMessage, decode_image
from common.runtime import Health, configure_logging, serve_health, stop_on_signal, wait_until_ready

logger = logging.getLogger("inference_consumer")

PROCESSED = Counter("inference_messages_total", "Images handled by outcome", ["outcome"])
RETRIES = Counter("inference_retries_total", "Retried calls to the ML server")
CALL_SECONDS = Histogram("inference_call_seconds", "Duration of successful ML server calls")

RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}


class InferenceUnavailable(RuntimeError):
    """The ML server did not answer successfully within the retry budget."""


class InferenceClient:
    def __init__(
        self,
        url: str,
        timeout: float = 5.0,
        max_attempts: int = 5,
        backoff: float = 0.5,
        session: requests.Session | None = None,
        sleep: Callable[[float], Any] = time.sleep,
        on_attempt: Callable[[], None] = lambda: None,
    ):
        self.url = url
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.backoff = backoff
        self.session = session or requests.Session()
        self.sleep = sleep
        self.on_attempt = on_attempt

    def predict(self, message: dict[str, Any]) -> dict[str, Any]:
        payload = {"ID": message["ID"], "Data": message["Data"]}
        failure = ""
        for attempt in range(1, self.max_attempts + 1):
            self.on_attempt()
            try:
                started = time.perf_counter()
                response = self.session.post(self.url, json=payload, timeout=self.timeout)
                if response.status_code == 200:
                    result = response.json()
                    CALL_SECONDS.observe(time.perf_counter() - started)
                    return result
                failure = f"HTTP {response.status_code}: {response.text[:200]}"
                if response.status_code not in RETRYABLE_STATUS:
                    raise InvalidMessage(f"rejected by ML server, {failure}")
            except requests.RequestException as exc:
                failure = f"{type(exc).__name__}: {exc}"
            if attempt < self.max_attempts:
                RETRIES.inc()
                # Exponential backoff with jitter, so workers do not retry in step.
                delay = min(self.backoff * 2 ** (attempt - 1), 10) * random.uniform(0.5, 1)
                logger.warning("Attempt %d for %s failed: %s", attempt, message["ID"], failure)
                self.sleep(delay)
        raise InferenceUnavailable(f"{self.max_attempts} attempts failed, last: {failure}")


def handle(message: Message, client: InferenceClient, producer: Producer) -> str:
    """Process one image. On return, its outcome is durably stored in Kafka."""
    try:
        image = decode_image(message.value())
        prediction = client.predict(image)
    except (InvalidMessage, InferenceUnavailable) as exc:
        logger.error("Sending %s to the dead-letter topic: %s", message.key(), exc)
        send_to_dlq(producer, message, exc, "inference_consumer")
        return "dead_letter"
    result = {**prediction, "ID": image["ID"], "worker": socket.gethostname()}
    publish(producer, config.RESULTS_TOPIC, image["ID"], result)
    return "ok"


def run(
    consumer: Consumer,
    producer: Producer,
    client: InferenceClient,
    health: Health,
    stop: threading.Event,
) -> None:
    while not stop.is_set():
        health.beat()
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            check_error(message)
            continue
        outcome = handle(message, client, producer)
        commit(consumer, message)
        PROCESSED.labels(outcome).inc()


def main() -> None:
    configure_logging()
    stop = stop_on_signal()
    health = Health()
    serve_health(health, config.METRICS_PORT)

    client = InferenceClient(
        url=config.env("ML_SERVER_URL", "http://localhost:5000").rstrip("/") + "/predict",
        timeout=config.env("ML_TIMEOUT_SECONDS", 5.0, float),
        max_attempts=config.env("ML_MAX_ATTEMPTS", 5, int),
        backoff=config.env("ML_BACKOFF_SECONDS", 0.5, float),
        sleep=stop.wait,
        on_attempt=health.beat,
    )
    producer = make_producer()
    consumer = make_consumer(config.env("CONSUMER_GROUP", "inference-workers"))
    try:
        topics = [config.IMAGES_TOPIC, config.RESULTS_TOPIC, config.DLQ_TOPIC]
        wait_until_ready("Kafka", lambda: check_topics(consumer, topics), health, stop)
        consumer.subscribe([config.IMAGES_TOPIC])
        health.ready = True
        logger.info("Consuming %s", config.IMAGES_TOPIC)
        run(consumer, producer, client, health, stop)
    finally:
        health.ready = False
        consumer.close()
        producer.flush(10)
        logger.info("Stopped")


if __name__ == "__main__":
    main()
