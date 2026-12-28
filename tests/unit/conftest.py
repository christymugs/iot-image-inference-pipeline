import base64
import io
import json

import pytest
from PIL import Image


class FakeMessage:
    def __init__(self, value, topic="iot_images", key=b"key", error=None):
        self._value, self._topic, self._key, self._error = value, topic, key, error

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def error(self):
        return self._error

    def partition(self):
        return 3

    def offset(self):
        return 42


class FakeProducer:
    """Records messages, or reports `error` to every delivery callback."""

    def __init__(self, error=None):
        self.error = error
        self.messages = []
        self._callbacks = []

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.messages.append({"topic": topic, "key": key, "value": value, "headers": headers})
        self._callbacks.append(on_delivery)

    def flush(self, _timeout=None):
        for callback in self._callbacks:
            callback(self.error, None)
        self._callbacks.clear()
        return 0


@pytest.fixture
def jpeg() -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (32, 32), (200, 30, 30)).save(buffer, format="JPEG")
    return buffer.getvalue()


@pytest.fixture
def image_value(jpeg) -> bytes:
    return json.dumps(
        {"ID": "a1", "GroundTruth": "cat", "Data": base64.b64encode(jpeg).decode()}
    ).encode()
