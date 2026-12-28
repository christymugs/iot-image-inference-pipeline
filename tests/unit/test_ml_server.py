import base64
import io
import json
from pathlib import Path

import numpy as np
import pytest
import torch
from PIL import Image

from ml_server import create_app
from model import CLASSES, CifarResNet, load_model, preprocess

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def http():
    return create_app(CifarResNet().eval()).test_client()


def test_predict_returns_a_cifar_label(http, image_value):
    response = http.post("/predict", data=image_value, content_type="application/json")
    assert response.status_code == 200
    assert response.json["ID"] == "a1"
    assert response.json["inferred_value"] == CLASSES[response.json["class_index"]]
    assert 0 <= response.json["confidence"] <= 1


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"junk",
        json.dumps({"ID": "a"}).encode(),
        json.dumps({"ID": "a", "Data": "***"}).encode(),
        json.dumps({"ID": "a", "Data": base64.b64encode(b"not an image").decode()}).encode(),
    ],
)
def test_bad_requests_get_400(http, body):
    assert http.post("/predict", data=body).status_code == 400


def test_truncated_image_gets_400(http, jpeg):
    body = json.dumps({"ID": "a", "Data": base64.b64encode(jpeg[: len(jpeg) // 2]).decode()})
    assert http.post("/predict", data=body).status_code == 400


def test_oversized_request_gets_413(http):
    assert http.post("/predict", data=b"x" * (3 * 1024 * 1024)).status_code == 413


def test_operational_endpoints(http):
    assert http.get("/healthz").status_code == 200
    assert http.get("/readyz").status_code == 200
    assert b"ml_predictions_total" in http.get("/metrics").data


@pytest.mark.parametrize(("mode", "size"), [("RGB", (32, 32)), ("L", (64, 48)), ("RGBA", (8, 8))])
def test_preprocess_accepts_other_shapes(mode, size):
    buffer = io.BytesIO()
    Image.new(mode, size).save(buffer, format="PNG")
    assert preprocess(buffer.getvalue()).shape == (1, 3, 32, 32)


def test_shipped_weights_match_the_label_order():
    """Guards against the original bug: a model whose classes are not CIFAR-10's."""
    model = load_model(str(ROOT / "src/ml_server/weights/cifar_resnet.pt"))
    sample = np.load(ROOT / "tests/fixtures/cifar10_sample.npz")
    batches = []
    for array in sample["images"]:
        buffer = io.BytesIO()
        Image.fromarray(array).save(buffer, format="PNG")
        batches.append(preprocess(buffer.getvalue()))
    with torch.inference_mode():
        predicted = model(torch.cat(batches)).argmax(1).numpy()
    assert (predicted == sample["labels"]).mean() >= 0.85
