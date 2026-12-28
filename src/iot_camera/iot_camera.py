"""Simulated IoT cameras that double as the load generator and benchmark client.

Images come from the CIFAR-10 test split, which the model never saw in training.
Send and receive times use the same monotonic clock in one process, so latency
is not affected by clock skew between machines.
"""

from __future__ import annotations

import base64
import csv
import io
import json
import logging
import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
from confluent_kafka import Consumer, Producer, TopicPartition
from PIL import Image, ImageFilter

from common import config
from common.kafka import check_error, make_consumer, make_producer
from common.messages import InvalidMessage, decode_result
from common.runtime import configure_logging

logger = logging.getLogger("iot_camera")

CLASSES = ["airplane", "automobile", "bird", "cat", "deer", "dog", "frog", "horse", "ship", "truck"]


@dataclass
class Tracker:
    """Thread-safe record of what was sent and what came back."""

    labels: dict[str, str] = field(default_factory=dict)
    sent: dict[str, float] = field(default_factory=dict)
    received: dict[str, float] = field(default_factory=dict)
    predictions: dict[str, str] = field(default_factory=dict)
    failed: set[str] = field(default_factory=set)
    duplicates: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record_sent(self, message_id: str, label: str, now: float) -> None:
        with self.lock:
            self.labels[message_id] = label
            self.sent[message_id] = now

    def record_failed(self, message_id: str) -> None:
        with self.lock:
            self.failed.add(message_id)

    def record_result(self, message_id: str, prediction: str, now: float) -> None:
        with self.lock:
            if message_id not in self.sent:
                return  # another camera's image
            if message_id in self.received:
                self.duplicates += 1
                return
            self.received[message_id] = now
            self.predictions[message_id] = prediction

    def complete(self) -> bool:
        with self.lock:
            return len(self.received) + len(self.failed) >= len(self.sent)

    def summary(self) -> dict[str, Any]:
        with self.lock:
            latencies = np.array([self.received[i] - self.sent[i] for i in self.received]) * 1000
            total, done = len(self.sent), len(self.received)
            result: dict[str, Any] = {
                "images_sent": total,
                "results_received": done,
                "send_failures": len(self.failed),
                "missing_results": total - done - len(self.failed),
                "duplicate_results": self.duplicates,
                "success_percent": round(100 * done / total, 3) if total else 0.0,
            }
            if done:
                elapsed = max(self.received.values()) - min(self.sent.values())
                correct = sum(self.predictions[i] == self.labels[i] for i in self.received)
                p50, p95, p99 = np.percentile(latencies, [50, 95, 99])
                result |= {
                    "duration_seconds": round(elapsed, 3),
                    "throughput_images_per_second": round(done / elapsed, 2) if elapsed else 0.0,
                    "latency_ms": {
                        "p50": round(float(p50), 1),
                        "p95": round(float(p95), 1),
                        "p99": round(float(p99), 1),
                        "max": round(float(latencies.max()), 1),
                    },
                    "accuracy": round(correct / done, 4),
                }
            return result


def encode_image(array: np.ndarray, blur_range: tuple[float, float], rng: random.Random) -> str:
    image = Image.fromarray(array)
    if blur_range[1] > 0:
        image = image.filter(ImageFilter.GaussianBlur(rng.uniform(*blur_range)))
    buffer = io.BytesIO()
    image.save(buffer, format="JPEG")
    return base64.b64encode(buffer.getvalue()).decode()


def assign_to_end(consumer: Consumer, topic: str) -> None:
    """Read only results published from now on, without waiting for a rebalance."""
    metadata = consumer.list_topics(topic, timeout=30).topics[topic]
    if not metadata.partitions:
        raise SystemExit(f"Topic {topic} does not exist")
    assignment = []
    for partition in metadata.partitions:
        position = TopicPartition(topic, partition)
        position.offset = consumer.get_watermark_offsets(position, timeout=30)[1]
        assignment.append(position)
    consumer.assign(assignment)


def receive(consumer: Consumer, tracker: Tracker, stop: threading.Event) -> None:
    while not stop.is_set():
        message = consumer.poll(0.2)
        if message is None:
            continue
        now = time.perf_counter()
        if message.error():
            check_error(message)
            continue
        try:
            result = decode_result(message.value())
        except InvalidMessage:
            continue
        tracker.record_result(result["ID"], result["inferred_value"], now)


def send(
    producer: Producer, tracker: Tracker, payloads: list[tuple[str, str]], rate: float
) -> None:
    """Open-loop load: the send schedule does not slow down if the system does."""

    def on_delivery(error, message) -> None:
        if error is not None:
            logger.error("Could not deliver image: %s", error)
            tracker.record_failed(message.key().decode())

    started = time.perf_counter()
    for index, (label, data) in enumerate(payloads):
        if rate > 0:
            delay = started + index / rate - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
        message_id = str(uuid.uuid4())
        body = {
            "ID": message_id,
            "GroundTruth": label,
            "Data": data,
            "SentAt": datetime.now(UTC).isoformat(),
        }
        tracker.record_sent(message_id, label, time.perf_counter())
        producer.produce(
            config.IMAGES_TOPIC, key=message_id, value=json.dumps(body), on_delivery=on_delivery
        )
        producer.poll(0)
    producer.flush(60)


def write_results(tracker: Tracker, summary: dict[str, Any], directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    with (directory / "results.csv").open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["message_id", "ground_truth", "prediction", "latency_ms"])
        for message_id, sent in tracker.sent.items():
            received = tracker.received.get(message_id)
            latency = "" if received is None else round((received - sent) * 1000, 2)
            writer.writerow(
                [
                    message_id,
                    tracker.labels[message_id],
                    tracker.predictions.get(message_id),
                    latency,
                ]
            )


def main() -> None:
    configure_logging()
    count = config.env("NUM_IMAGES", 250, int)
    rate = config.env("IMAGES_PER_SECOND", 5.0, float)
    timeout = config.env("RESULT_TIMEOUT_SECONDS", 60.0, float)
    settle = config.env("DUPLICATE_WAIT_SECONDS", 2.0, float)
    blur = (config.env("BLUR_MIN", 0.5, float), config.env("BLUR_MAX", 2.0, float))
    rng = random.Random(config.env("SEED", 0, int))
    if count < 1:
        raise SystemExit("NUM_IMAGES must be at least 1")

    dataset = np.load(config.env("DATASET_PATH", "/data/test.npz"))
    images, labels = dataset["images"], dataset["labels"]
    order = [rng.randrange(len(images)) for _ in range(count)]
    payloads = [(CLASSES[labels[i]], encode_image(images[i], blur, rng)) for i in order]

    tracker, stop = Tracker(), threading.Event()
    consumer = make_consumer(f"camera-{uuid.uuid4()}")
    assign_to_end(consumer, config.RESULTS_TOPIC)
    receiver = threading.Thread(target=receive, args=(consumer, tracker, stop))
    receiver.start()
    try:
        logger.info("Sending %d images at %s", count, f"{rate}/s" if rate > 0 else "full speed")
        send(make_producer(), tracker, payloads, rate)
        deadline = time.monotonic() + timeout
        while not tracker.complete() and time.monotonic() < deadline:
            time.sleep(0.05)
        time.sleep(settle)  # late duplicates still count
    finally:
        stop.set()
        receiver.join()
        consumer.close()

    summary = tracker.summary()
    output = config.env("RESULTS_DIR", "")
    if output:
        write_results(tracker, summary, Path(output))
    print(json.dumps(summary), flush=True)
    if summary["results_received"] < summary["images_sent"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
