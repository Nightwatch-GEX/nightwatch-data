import random
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
# In a clean environment with a wheel installed, run python -I -m pytest tests
# to exercise that distribution without the source tree shadowing it.
if not sys.flags.isolated:
    sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from server import TOKEN, FakeApi, FakeStream

from nightwatch_data import Client
from nightwatch_data import link as stream_module


@pytest.fixture(autouse=True)
def no_proxy(monkeypatch):
    for name in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def api():
    fake = FakeApi()
    yield fake
    fake.close()


@pytest.fixture
def client(api):
    with Client("test-key", base_url=api.url) as c:
        yield c


@pytest.fixture
def naps(monkeypatch):
    """Record waits instead of waiting. The clock moves on as if they had happened."""
    waits, real = [], time.monotonic
    monkeypatch.setattr(random, "uniform", lambda low, high: low)
    monkeypatch.setattr(time, "sleep", waits.append)
    monkeypatch.setattr(time, "monotonic", lambda: real() + sum(waits))
    return waits


@pytest.fixture
def streams(api, client, monkeypatch):
    """Open a stream against scripted connections, with short pauses."""
    fakes = []
    monkeypatch.setattr(stream_module, "LONGEST_PAUSE", 0.05)

    def start(*scripts, **options):
        fake = FakeStream(*scripts, **options)
        fakes.append(fake)
        api.script["/v1/stream/token"] = [(200, {}, {"data": {**TOKEN, "url": fake.url, "flow_url": fake.url}})]
        return fake

    yield start
    client.close()
    for fake in fakes:
        fake.close()
    assert not [t for t in threading.enumerate() if t.name == "nightwatch-feed"], "a feed thread was left running"
