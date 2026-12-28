"""End-to-end checks against the Docker Compose stack (`make up`)."""

import base64
import io
import json
import os
import time
import uuid
from pathlib import Path

import numpy as np
import pytest
from confluent_kafka import Consumer, Producer
from PIL import Image
from pymongo import MongoClient

CLASSES = ["airplane", "automobile", "bird", "cat", "deer"]
CLASSES += ["dog", "frog", "horse", "ship", "truck"]
ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")


@pytest.fixture(scope="session")
def collection():
    env = dict(
        line.split("=", 1)
        for line in (ROOT / ".env").read_text().splitlines()
        if "=" in line and not line.startswith("#")
    )
    user, password = env["MONGO_APP_USERNAME"], env["MONGO_APP_PASSWORD"]
    client = MongoClient(f"mongodb://{user}:{password}@localhost:27018/iot")
    yield client["iot"]["images"]
    client.close()


@pytest.fixture(scope="session")
def producer():
    return Producer({"bootstrap.servers": BOOTSTRAP})


@pytest.fixture
def ids(collection):
    """Unique message IDs whose documents are removed afterwards."""
    used = []

    def make():
        used.append(f"test-{uuid.uuid4()}")
        return used[-1]

    yield make
    collection.delete_many({"_id": {"$in": used}})


def send(producer, topic, key, value):
    producer.produce(topic, key=key, value=value if isinstance(value, bytes) else json.dumps(value))
    assert producer.flush(15) == 0


def encoded(array):
    buffer = io.BytesIO()
    Image.fromarray(array).save(buffer, format="JPEG", quality=95)
    return base64.b64encode(buffer.getvalue()).decode()


def wait_for(check, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.2)
    pytest.fail("condition was not met in time")


def test_images_are_classified_and_stored(producer, collection, ids):
    sample = np.load(ROOT / "tests/fixtures/cifar10_sample.npz")
    batch = {}
    for array, label in zip(sample["images"][:50], sample["labels"][:50], strict=True):
        message_id = ids()
        batch[message_id] = CLASSES[label]
        body = {"ID": message_id, "GroundTruth": CLASSES[label], "Data": encoded(array)}
        send(producer, "iot_images", message_id, body)
    query = {
        "_id": {"$in": list(batch)},
        "inference": {"$exists": True},
        "image": {"$exists": True},
    }
    wait_for(lambda: collection.count_documents(query) == len(batch))
    correct = sum(d["inference"] == batch[d["_id"]] for d in collection.find(query))
    assert correct / len(batch) >= 0.8


def test_result_arriving_before_its_image(producer, collection, ids):
    message_id = ids()
    result = {"ID": message_id, "inferred_value": "early", "confidence": 1.0}
    send(producer, "inference_result", message_id, result)
    wait_for(lambda: collection.find_one({"_id": message_id, "inference": "early"}))
    image = {
        "ID": message_id,
        "GroundTruth": "cat",
        "Data": encoded(np.zeros((32, 32, 3), "uint8")),
    }
    send(producer, "iot_images", message_id, image)
    wait_for(lambda: collection.find_one({"_id": message_id, "ground_truth": "cat"}))
    assert collection.count_documents({"_id": message_id}) == 1


def test_duplicate_images_produce_one_document(producer, collection, ids):
    message_id = ids()
    image = {
        "ID": message_id,
        "GroundTruth": "dog",
        "Data": encoded(np.zeros((32, 32, 3), "uint8")),
    }
    for _ in range(3):
        send(producer, "iot_images", message_id, image)
    wait_for(lambda: collection.find_one({"_id": message_id, "inference": {"$exists": True}}))
    time.sleep(1)
    assert collection.count_documents({"_id": message_id}) == 1


@pytest.mark.parametrize(
    "value",
    [b"not json", json.dumps({"ID": "x", "Data": base64.b64encode(b"no image").decode()}).encode()],
    ids=["malformed-json", "undecodable-image"],
)
def test_poison_messages_go_to_the_dlq(producer, collection, ids, value):
    key = ids()
    send(producer, "iot_images", key, value)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"test-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(["iot_images_dlq"])
    try:

        def dead_letter():
            message = consumer.poll(0.5)
            if message and not message.error() and message.key() == key.encode():
                return message
            return None

        message = wait_for(dead_letter)
    finally:
        consumer.close()
    assert message.value() == value
    assert dict(message.headers())["source_topic"] == b"iot_images"

    # The pipeline must keep working after a poison message.
    message_id = ids()
    image = {
        "ID": message_id,
        "GroundTruth": "cat",
        "Data": encoded(np.zeros((32, 32, 3), "uint8")),
    }
    send(producer, "iot_images", message_id, image)
    wait_for(lambda: collection.find_one({"_id": message_id, "inference": {"$exists": True}}))
