import json

import pytest

from common.messages import InvalidMessage, decode_image, decode_result, image_bytes


@pytest.mark.parametrize(
    "value",
    [
        None,
        b"",
        b"not json",
        b"\xff\xfe",
        b"[]",
        b"{}",
        b'{"ID": "a"}',
        b'{"ID": 7, "Data": "eA=="}',
        b'{"ID": "", "Data": "eA=="}',
    ],
)
def test_malformed_images_are_invalid(value):
    with pytest.raises(InvalidMessage):
        decode_image(value)


def test_valid_image_round_trips(image_value, jpeg):
    message = decode_image(image_value)
    assert message["ID"] == "a1"
    assert image_bytes(message) == jpeg


def test_bad_base64_is_invalid():
    with pytest.raises(InvalidMessage):
        image_bytes({"Data": "***"})


def test_result_requires_a_label():
    with pytest.raises(InvalidMessage):
        decode_result(json.dumps({"ID": "a", "inferred_value": 3}).encode())
