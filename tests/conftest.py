from __future__ import annotations

import asyncio
import threading

import pytest
import redis

from miniredis.server import MiniRedisServer


class FakeClock:
    """Controllable millisecond clock for deterministic expiry tests."""

    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self.ms = start_ms

    def __call__(self) -> int:
        return self.ms

    def advance(self, ms: int) -> None:
        self.ms += ms


@pytest.fixture
def clock():
    return FakeClock()


class ServerThread:
    """Runs a MiniRedisServer on a free port (port 0) in a background thread."""

    def __init__(self, **kwargs) -> None:
        self.server = MiniRedisServer(host="127.0.0.1", port=0, **kwargs)
        self._ready = threading.Event()
        self._error: BaseException | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._serve_task: asyncio.Task | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)

    @property
    def port(self) -> int:
        return self.server.port

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        self._loop = loop
        try:
            loop.run_until_complete(self.server.start())
        except BaseException as err:  # report startup failures to the test
            self._error = err
            self._ready.set()
            loop.close()
            return
        self._serve_task = loop.create_task(self.server.serve_forever())
        self._ready.set()
        try:
            loop.run_until_complete(self._serve_task)
        except asyncio.CancelledError:
            pass  # stop() cancels serving
        loop.run_until_complete(self.server.close())
        loop.close()

    def start(self) -> "ServerThread":
        self._thread.start()
        if not self._ready.wait(10):
            raise RuntimeError("server did not start")
        if self._error is not None:
            raise self._error
        return self

    def stop(self) -> None:
        if self._loop is not None and self._serve_task is not None and self._thread.is_alive():
            self._loop.call_soon_threadsafe(self._serve_task.cancel)
        self._thread.join(10)
        assert not self._thread.is_alive(), "server thread did not stop"

    def client(self, **kwargs) -> redis.Redis:
        kwargs.setdefault("protocol", 2)
        return redis.Redis(host="127.0.0.1", port=self.port, **kwargs)


@pytest.fixture
def server():
    srv = ServerThread().start()
    yield srv
    srv.stop()


@pytest.fixture
def r(server):
    client = server.client()
    yield client
    client.close()
