import base64
import io
import random

import numpy as np
from PIL import Image

from iot_camera import CLASSES, Tracker, encode_image
from model import CLASSES as MODEL_CLASSES


def test_camera_and_model_agree_on_labels():
    assert tuple(CLASSES) == MODEL_CLASSES


def test_summary_counts_missing_and_duplicates():
    tracker = Tracker()
    for i in range(4):
        tracker.record_sent(str(i), "cat", float(i))
    tracker.record_result("0", "cat", 0.1)
    tracker.record_result("1", "dog", 1.3)
    tracker.record_result("1", "dog", 1.4)
    tracker.record_result("someone-else", "dog", 1.5)
    tracker.record_failed("2")
    summary = tracker.summary()
    assert not tracker.complete()
    assert summary["results_received"] == 2
    assert summary["send_failures"] == 1
    assert summary["missing_results"] == 1
    assert summary["duplicate_results"] == 1
    assert summary["success_percent"] == 50
    assert summary["accuracy"] == 0.5
    assert summary["latency_ms"]["p50"] == 200
    assert summary["throughput_images_per_second"] == round(2 / 1.3, 2)


def test_summary_without_results():
    tracker = Tracker()
    tracker.record_sent("0", "cat", 0.0)
    assert tracker.summary()["success_percent"] == 0


def test_encoded_image_is_a_blurred_jpeg():
    array = np.random.default_rng(0).integers(0, 255, (32, 32, 3), dtype=np.uint8)
    data = encode_image(array, (2.0, 2.0), random.Random(0))
    image = Image.open(io.BytesIO(base64.b64decode(data)))
    assert (image.format, image.size) == ("JPEG", (32, 32))
    assert np.asarray(image).std() < array.std() / 2
