import asyncio
import threading

import pytest

from fakes.fal_queue import EndpointBehavior, FakeFal


class FakeFalThread:
    """Runs FakeFal on its own event loop so tests and subprocesses can call it."""

    def __init__(self, behaviors=None):
        self.loop = asyncio.new_event_loop()
        self.server = FakeFal(behaviors or {})
        ready = threading.Event()

        def run():
            asyncio.set_event_loop(self.loop)
            self.loop.run_until_complete(self.server.start())
            ready.set()
            self.loop.run_forever()
        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()
        ready.wait(5)

    @property
    def url(self):
        return self.server.url

    def stop(self):
        fut = asyncio.run_coroutine_threadsafe(self.server.stop(), self.loop)
        fut.result(5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(5)


@pytest.fixture
def fake_fal():
    started = []

    def make(behaviors=None):
        f = FakeFalThread(behaviors)
        started.append(f)
        return f
    yield make
    for f in started:
        f.stop()


@pytest.fixture
def B():
    return EndpointBehavior
