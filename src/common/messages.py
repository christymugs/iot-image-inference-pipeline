"""Decoding and validation of the messages exchanged over Kafka."""

from __future__ import annotations

import base64
import binascii
import json
from typing import Any


class InvalidMessage(ValueError):
    """The message can never be processed, so retrying is pointless."""


def _decode(value: bytes | None, fields: tuple[str, ...]) -> dict[str, Any]:
    try:
        message = json.loads(value or b"")
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidMessage(f"not valid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise InvalidMessage("message is not a JSON object")
    for field in fields:
        if not isinstance(message.get(field), str) or not message[field]:
            raise InvalidMessage(f"missing or invalid field {field!r}")
    return message


def decode_image(value: bytes | None) -> dict[str, Any]:
    return _decode(value, ("ID", "Data"))


def decode_result(value: bytes | None) -> dict[str, Any]:
    return _decode(value, ("ID", "inferred_value"))


def image_bytes(message: dict[str, Any]) -> bytes:
    try:
        return base64.b64decode(message["Data"], validate=True)
    except (binascii.Error, ValueError) as exc:
        raise InvalidMessage(f"image is not valid base64: {exc}") from exc
