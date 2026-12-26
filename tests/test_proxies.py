"""Exercise environment selection without opening a connection outside loopback."""

import asyncio
import importlib.util

import pytest

from nightwatch_data import AsyncClient, ConnectionFailed
from nightwatch_data.connection import _proxy


def test_mixed_proxy_selects_http_for_rest_and_bypasses_local_websocket(api, client, streams, monkeypatch):
    ws = streams(lambda p: (p.accept(), p.receive(3)))
    # The loopback service acts as an HTTP proxy. The absolute URL must reach it unchanged.
    target = "http://example.invalid"
    api.script[target + "/v1/health"] = [(200, {}, {"data": "ok"})]
    monkeypatch.setenv("http_proxy", api.url)
    monkeypatch.setenv("https_proxy", api.url)
    monkeypatch.setenv("all_proxy", "socks5://127.0.0.1:1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    assert _proxy("wss://example.invalid/feed") == _proxy("https://example.invalid") == api.url
    assert _proxy(ws.url) is None

    async def run():
        async with AsyncClient("fixture", base_url=target) as c:
            assert (await c.meta.health())["data"] == "ok"

    asyncio.run(run())
    with client.feed.subscribe("pulse", tickers=["SPY"]) as reader:
        assert next(reader)["type"] == "subscribed"
    assert [req[1] for req in api.seen] == [target + "/v1/health", "/v1/stream/token"]
    assert ws.connections == 1


@pytest.mark.skipif(importlib.util.find_spec("socksio") is not None, reason="SOCKS extra already installed")
def test_socks_only_configuration_gives_actionable_error(monkeypatch):
    monkeypatch.setenv("all_proxy", "socks5://127.0.0.1:1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")

    async def run():
        with pytest.raises(ConnectionFailed, match=r"httpx\[socks\]"):
            async with AsyncClient("fixture", base_url="https://example.invalid"):
                pytest.fail("A required proxy cannot silently become a direct connection")

    asyncio.run(run())
