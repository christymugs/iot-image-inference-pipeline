"""Stateless HTTP inference service for CIFAR-10 images."""

from __future__ import annotations

import logging
import time
from pathlib import Path

import torch
from flask import Flask, Response, jsonify, request
from PIL import Image, UnidentifiedImageError
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from common import config
from common.messages import InvalidMessage, decode_image, image_bytes
from model import CLASSES, load_model, preprocess

logger = logging.getLogger("ml_server")

PREDICTIONS = Counter("ml_predictions_total", "Predictions by class", ["predicted_class"])
REJECTED = Counter("ml_rejected_total", "Requests rejected as invalid")
MODEL_SECONDS = Histogram(
    "ml_model_seconds",
    "Preprocessing and forward pass duration",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)


def create_app(model: torch.nn.Module | None = None) -> Flask:
    torch.set_num_threads(config.env("TORCH_THREADS", 1, int))
    # Small limit: the pipeline only handles thumbnails.
    Image.MAX_IMAGE_PIXELS = 4_000_000
    if model is None:
        default = Path(__file__).parent / "weights" / "cifar_resnet.pt"
        model = load_model(config.env("MODEL_PATH", str(default)))
    version = config.env("MODEL_VERSION", "cifar-resnet20x2-v1")

    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 2 * 1024 * 1024

    @app.post("/predict")
    def predict():
        try:
            message = decode_image(request.get_data())
            started = time.perf_counter()
            batch = preprocess(image_bytes(message))
        except (
            InvalidMessage,
            UnidentifiedImageError,
            Image.DecompressionBombError,
            OSError,
        ) as exc:
            REJECTED.inc()
            return jsonify(error=str(exc)), 400
        with torch.inference_mode():
            probabilities = model(batch).softmax(dim=1)[0]
        confidence, index = probabilities.max(dim=0)
        label = CLASSES[int(index)]
        MODEL_SECONDS.observe(time.perf_counter() - started)
        PREDICTIONS.labels(label).inc()
        return jsonify(
            ID=message["ID"],
            inferred_value=label,
            class_index=int(index),
            confidence=round(float(confidence), 4),
            model_version=version,
        )

    @app.get("/healthz")
    @app.get("/readyz")
    def health():
        # The model is loaded before the server starts to listen.
        return jsonify(status="ok", model_version=version)

    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(), content_type=CONTENT_TYPE_LATEST)

    return app


if __name__ == "__main__":
    create_app().run(host="127.0.0.1", port=5000)
