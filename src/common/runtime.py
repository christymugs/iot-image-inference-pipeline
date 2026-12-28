"""Health endpoints, metrics endpoint and signal handling for the workers."""

from __future__ import annotations

import logging
import signal
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

logger = logging.getLogger(__name__)


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )


class Health:
    """Live while the main loop keeps beating; ready once dependencies respond."""

    def __init__(self, max_silence_seconds: float = 90):
        self.ready = False
        self.max_silence_seconds = max_silence_seconds
        self._last_beat = time.monotonic()

    def beat(self) -> None:
        self._last_beat = time.monotonic()

    @property
    def live(self) -> bool:
        return time.monotonic() - self._last_beat < self.max_silence_seconds


def serve_health(health: Health, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/metrics":
                self._reply(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif self.path == "/healthz":
                self._reply(200 if health.live else 503)
            elif self.path == "/readyz":
                self._reply(200 if health.live and health.ready else 503)
            else:
                self._reply(404)

        def _reply(self, status: int, body: bytes = b"", content_type: str = "text/plain") -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args) -> None:
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)  # noqa: S104
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def stop_on_signal() -> threading.Event:
    """Finish the current message on SIGTERM or SIGINT, then exit."""
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    return stop


def wait_until_ready(
    name: str,
    check: Callable[[], None],
    health: Health,
    stop: threading.Event,
    timeout: float = 180,
    interval: float = 2,
) -> None:
    """Retry `check` until it stops raising, so services can start in any order."""
    deadline = time.monotonic() + timeout
    while not stop.is_set():
        health.beat()
        try:
            check()
            return
        except Exception as exc:
            if time.monotonic() >= deadline:
                raise
            logger.info("Waiting for %s: %s", name, exc)
            stop.wait(interval)
