import json

import pytest
from conftest import FakeMessage, FakeProducer
from pymongo.errors import AutoReconnect

import db_consumer as db


class FakeCollection:
    """Applies `$set` upserts, optionally failing the first few writes."""

    def __init__(self, failures=0):
        self.documents, self.failures, self.calls = {}, failures, 0

    def bulk_write(self, operations, ordered):
        assert ordered is False
        self.calls += 1
        if self.calls <= self.failures:
            raise AutoReconnect("down")
        for operation in operations:
            assert operation._upsert is True
            document = self.documents.setdefault(operation._filter["_id"], {})
            document.update(operation._doc["$set"])


@pytest.fixture
def messages(image_value):
    result = json.dumps({"ID": "a1", "inferred_value": "cat", "confidence": 0.8}).encode()
    return [FakeMessage(image_value), FakeMessage(result, topic="inference_result")]


@pytest.mark.parametrize("order", [(0, 1), (1, 0), (0, 1, 0, 1), (1, 1, 0)])
def test_any_arrival_order_gives_one_complete_document(messages, order, jpeg):
    collection = FakeCollection()
    for index in order:
        db.process_batch([messages[index]], collection, FakeProducer())
    (document,) = collection.documents.values()
    assert document["ground_truth"] == "cat"
    assert document["inference"] == "cat"
    assert document["image"] == jpeg


def test_one_bad_message_does_not_block_the_batch(messages):
    collection, producer = FakeCollection(), FakeProducer()
    bad_result = FakeMessage(b"junk", topic="inference_result")
    db.process_batch([FakeMessage(b"junk"), bad_result, *messages], collection, producer)
    assert list(collection.documents) == ["a1"]
    # Bad images are dead-lettered by the inference consumer, not twice.
    assert [m["topic"] for m in producer.messages] == ["iot_images_dlq"]


def test_write_retries_then_succeeds(messages):
    collection = FakeCollection(failures=2)
    db.write_with_retry(collection, [db.to_operation(m) for m in messages], sleep=lambda _: None)
    assert collection.calls == 3
    assert "a1" in collection.documents


def test_write_gives_up_so_offsets_stay_uncommitted(messages):
    with pytest.raises(AutoReconnect):
        db.write_with_retry(
            FakeCollection(failures=9),
            [db.to_operation(messages[0])],
            max_attempts=3,
            sleep=lambda _: None,
        )
