import threading
import urllib.error
import urllib.request

import pytest

from common import config
from common.runtime import Health, serve_health, wait_until_ready


def status(port, path):
    try:
        return urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5).status
    except urllib.error.HTTPError as error:
        return error.code


def test_probes_follow_worker_state():
    health = Health(max_silence_seconds=60)
    server = serve_health(health, 0)
    port = server.server_port
    try:
        assert status(port, "/healthz") == 200
        assert status(port, "/readyz") == 503
        health.ready = True
        assert status(port, "/readyz") == 200
        assert status(port, "/metrics") == 200
        assert status(port, "/other") == 404
        health.max_silence_seconds = 0  # the main loop has stalled
        assert status(port, "/healthz") == 503
        assert status(port, "/readyz") == 503
    finally:
        server.shutdown()
        server.server_close()


def test_invalid_setting_stops_startup(monkeypatch):
    monkeypatch.setenv("BATCH_SIZE", "many")
    with pytest.raises(SystemExit, match="BATCH_SIZE"):
        config.env("BATCH_SIZE", 1, int)
    monkeypatch.delenv("MONGO_URI", raising=False)
    with pytest.raises(SystemExit, match="MONGO_URI"):
        config.required("MONGO_URI")


def test_startup_waits_for_dependencies():
    outcomes = [ConnectionError(), ConnectionError(), None]

    def check():
        if error := outcomes.pop(0):
            raise error

    wait_until_ready("Kafka", check, Health(), threading.Event(), interval=0)
    assert outcomes == []
    with pytest.raises(ConnectionError):
        outcomes.append(ConnectionError())
        wait_until_ready("Kafka", check, Health(), threading.Event(), timeout=0)
