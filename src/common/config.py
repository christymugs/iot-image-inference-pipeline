"""Settings read from environment variables, with validation at startup."""

from __future__ import annotations

import os
from collections.abc import Callable


def env[T](name: str, default: T, cast: Callable[[str], T] = str) -> T:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return cast(raw)
    except ValueError as exc:
        raise SystemExit(f"Invalid value for {name}: {raw!r}") from exc


def required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


KAFKA_BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")
IMAGES_TOPIC = env("IMAGES_TOPIC", "iot_images")
RESULTS_TOPIC = env("RESULTS_TOPIC", "inference_result")
DLQ_TOPIC = env("DLQ_TOPIC", "iot_images_dlq")
METRICS_PORT = env("METRICS_PORT", 8000, int)
