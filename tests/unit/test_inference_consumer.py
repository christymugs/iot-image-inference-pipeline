import json
import threading

import pytest
import requests
from confluent_kafka import KafkaError, KafkaException
from conftest import FakeMessage, FakeProducer

import inference_consumer as ic
from common.messages import InvalidMessage
from common.runtime import Health


class Response:
    def __init__(self, status, body=None, text=""):
        self.status_code, self._body, self.text = status, body, text

    def json(self):
        if self._body is None:
            raise requests.exceptions.JSONDecodeError("bad", "", 0)
        return self._body


class Session:
    def __init__(self, *outcomes):
        self.outcomes, self.calls = list(outcomes), []

    def post(self, url, json, timeout):
        self.calls.append({"url": url, "json": json, "timeout": timeout})
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


OK = Response(200, {"ID": "a1", "inferred_value": "cat", "confidence": 0.9})


def client(*outcomes, **options):
    delays = []
    options = {"max_attempts": 3, "timeout": 1.5, "sleep": delays.append} | options
    result = ic.InferenceClient("http://ml/predict", session=Session(*outcomes), **options)
    return result, delays


def test_sends_a_timeout_and_only_the_needed_fields():
    c, delays = client(OK)
    assert c.predict({"ID": "a1", "Data": "eA==", "GroundTruth": "dog"})["inferred_value"] == "cat"
    assert c.session.calls[0]["timeout"] == 1.5
    assert "GroundTruth" not in c.session.calls[0]["json"]
    assert delays == []


@pytest.mark.parametrize(
    "failure",
    [requests.Timeout(), requests.ConnectionError(), Response(503), Response(429), Response(200)],
)
def test_transient_failures_are_retried(failure):
    c, delays = client(failure, failure, OK)
    assert c.predict({"ID": "a1", "Data": "eA=="})["inferred_value"] == "cat"
    assert len(delays) == 2


def test_backoff_grows_and_is_capped():
    c, delays = client(*[requests.Timeout()] * 8, max_attempts=8, backoff=1)
    with pytest.raises(ic.InferenceUnavailable):
        c.predict({"ID": "a1", "Data": "eA=="})
    assert len(delays) == 7
    assert all(min(2**i, 10) / 2 <= delay <= min(2**i, 10) for i, delay in enumerate(delays))


def test_rejected_images_are_not_retried():
    c, _ = client(Response(400, text="bad image"))
    with pytest.raises(InvalidMessage):
        c.predict({"ID": "a1", "Data": "eA=="})
    assert len(c.session.calls) == 1


def test_success_publishes_a_result(image_value):
    producer = FakeProducer()
    assert ic.handle(FakeMessage(image_value), client(OK)[0], producer) == "ok"
    (sent,) = producer.messages
    assert (sent["topic"], sent["key"]) == ("inference_result", "a1")
    assert json.loads(sent["value"])["inferred_value"] == "cat"


@pytest.mark.parametrize(
    ("value", "outcomes"),
    [(b"junk", []), (None, [requests.Timeout()] * 3), (None, [Response(400)])],
)
def test_failures_reach_the_dlq_with_the_original_bytes(image_value, value, outcomes):
    value = value or image_value
    producer = FakeProducer()
    assert ic.handle(FakeMessage(value), client(*outcomes)[0], producer) == "dead_letter"
    (sent,) = producer.messages
    headers = dict(sent["headers"])
    assert (sent["topic"], sent["value"]) == ("iot_images_dlq", value)
    assert headers["source_topic"] == b"iot_images"
    assert headers["source_offset"] == b"42"
    assert headers["error"]


class FakeConsumer:
    def __init__(self, messages, stop):
        self.messages, self.stop, self.commits = messages, stop, []

    def poll(self, _timeout):
        message = self.messages.pop(0)
        if not self.messages:
            self.stop.set()
        return message

    def commit(self, message, asynchronous):
        assert asynchronous is False
        self.commits.append(message)


def test_offset_is_not_committed_when_kafka_rejects_the_result(image_value):
    stop = threading.Event()
    consumer = FakeConsumer([FakeMessage(image_value)], stop)
    producer = FakeProducer(error=KafkaError(KafkaError._MSG_TIMED_OUT))
    with pytest.raises(KafkaException):
        ic.run(consumer, producer, client(OK)[0], Health(), stop)
    assert consumer.commits == []


def test_offset_is_committed_after_success(image_value):
    stop = threading.Event()
    message = FakeMessage(image_value)
    consumer = FakeConsumer([None, message], stop)
    ic.run(consumer, FakeProducer(), client(OK)[0], Health(), stop)
    assert consumer.commits == [message]
