"""Control frames, credential lifetime and teardown over actual loopback WebSockets."""

import asyncio
import threading
from datetime import datetime, timedelta, timezone

import pytest
from server import TOKEN

from nightwatch_data import AsyncClient, Client, NightwatchError, StreamError

SYMBOL = "SPXW290615C06000000"


async def receive(reader, kind):
    message = await asyncio.wait_for(reader.__anext__(), 3)
    assert message["type"] == kind
    return message


def test_partial_retry_rejection_and_late_join(api, streams, monkeypatch):
    monkeypatch.setattr("nightwatch_data.channels.ASK_AGAIN_EVERY", 0)
    stop = threading.Event()

    def script(p):
        req = p.receive()
        p.send(dict(req, type="subscribed", tickers=["SPY"]))
        p.send(dict(req, type="subscribe_rejected", tickers=["IWM"], reason="restricted"))
        p.send(dict(req, type="subscribe_rejected", tickers=["QQQ"], reason="capacity"))
        p.ping()
        p.accept()
        stop.wait(5)

    ws = streams(script)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.stream("pulse", tickers=["SPY", "IWM", "QQQ"]) as batch:
                await receive(batch, "subscribed")
                assert (await receive(batch, "subscribe_rejected"))["tickers"] == ["IWM"]
                assert (await receive(batch, "subscribe_rejected"))["reason"] == "capacity"
                assert (await receive(batch, "subscribed"))["tickers"] == ["QQQ"]
                async with c.stream("pulse", tickers=["IWM"]) as joined:
                    assert (await receive(joined, "subscribe_rejected"))["reason"] == "restricted"
                    with pytest.raises(StreamError, match="restricted"):
                        await asyncio.wait_for(joined.__anext__(), 1)
                assert not batch.status().closed and batch.status().gaps == 0

    try:
        asyncio.run(main())
    finally:
        stop.set()
    assert [m["tickers"] for m in ws.received if m["type"] == "subscribe"] == [["SPY", "IWM", "QQQ"], ["QQQ"]]


def test_delayed_reply_cannot_restore_a_released_selector(api, streams):
    stop = threading.Event()
    ready = threading.Event()

    def script(p):
        p.accept()
        old = p.receive()
        ready.set()
        removed, new = p.receive(), p.receive()
        p.send(dict(old, type="subscribed"))
        p.send({"type": "pulse", "channel": "pulse", "ticker": "QQQ", "data": {"spot_usd": 10}})
        p.send(dict(new, type="subscribed"))
        p.send(dict(removed, type="unsubscribed"))
        p.send({"type": "pulse", "channel": "pulse", "ticker": "QQQ", "data": {"spot_usd": 20}})
        stop.wait(4)

    ws = streams(script)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.stream("pulse", tickers=["SPY"]) as first:
                await receive(first, "subscribed")
                async with c.stream("pulse", tickers=["QQQ"]):
                    assert await asyncio.to_thread(ready.wait, 2)
                async with c.stream("pulse", tickers=["QQQ"]) as replacement:
                    ack = await receive(replacement, "subscribed")
                    assert ack["id"] == ws.received[3]["id"]
                    assert (await receive(replacement, "pulse"))["data"]["spot_usd"] == 20
                    assert first.status().queued == 0

    try:
        asyncio.run(main())
    finally:
        stop.set()
    assert [m["type"] for m in ws.received[:4]] == ["subscribe", "subscribe", "unsubscribe", "subscribe"]
    assert ws.connections == 1


def test_mode_change_invalidates_queued_latest_and_expiry_ends_only_its_reader(api, streams):
    stop = threading.Event()

    def script(p):
        req = p.receive()
        p.send(dict(req, type="subscribed", mode="live"))
        p.send({"type": "data", "channel": "option-quotes", "mode": "live", "rows": [{"contract_symbol": SYMBOL}]})
        p.send(dict(req, type="subscribed", mode="snapshot", id=None))
        p.send(
            {"type": "unsubscribed", "channel": "option-quotes", "contracts": [SYMBOL], "reason": "expired", "id": None}
        )
        stop.wait(4)

    streams(script)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.stream("option-quotes", contracts=[SYMBOL], delivery="latest") as sub:
                while not sub.status().closed:
                    await asyncio.sleep(0.005)
                assert (await receive(sub, "subscribed"))["mode"] == "live"
                assert (await receive(sub, "subscribed"))["mode"] == "snapshot"
                assert (await receive(sub, "unsubscribed"))["reason"] == "expired"
                with pytest.raises(StreamError, match="expired"):
                    await sub.__anext__()
                assert sub.status().coalesced == 1

    try:
        asyncio.run(asyncio.wait_for(main(), 3))
    finally:
        stop.set()


@pytest.mark.parametrize("code", [4001, 4003])
def test_bad_handshake_refreshes_once_then_stops(api, streams, monkeypatch, code):
    monkeypatch.setattr("nightwatch_data.link.LONGEST_PAUSE", 0.01)
    ws = streams(lambda p: p.end(code), hello=False)
    api.script["/v1/stream/token"].append((200, {}, {"data": dict(TOKEN, url=ws.url, token="next_token")}))

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.stream("pulse", tickers=["SPY"]) as sub:
                with pytest.raises(StreamError, match=str(code)):
                    await asyncio.wait_for(sub.__anext__(), 2)
                assert sub.status().gaps == 0

    asyncio.run(main())
    assert ws.connections == len(api.seen) == 2
    assert "next_token" in ws.protocols[-1]


def test_existing_socket_needs_no_fresh_token_for_an_extra_ticker(api, streams, monkeypatch):
    stop = threading.Event()

    def script(p):
        p.accept()
        p.accept()
        stop.wait(4)

    ws = streams(script)

    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(minutes=15)

    api.script["/v1/stream/token"][0][2]["data"]["expires_at"] = (
        datetime.now(timezone.utc) + timedelta(minutes=10)
    ).isoformat()

    async def main():
        async with AsyncClient("fake", base_url=api.url, max_requests=1) as c:
            async with c.stream("index-price", tickers=["SPX"]) as first:
                await receive(first, "subscribed")
                monkeypatch.setattr("nightwatch_data.link.datetime", Later)
                async with c.stream("index-price", tickers=["NDX"]) as second:
                    await receive(second, "subscribed")
                    assert len(api.seen) == ws.connections == 1

    try:
        asyncio.run(main())
    finally:
        stop.set()


def test_silent_socket_recovers_and_stop_wakes_waiters(api, streams, monkeypatch):
    stop = threading.Event()
    monkeypatch.setattr("nightwatch_data.link.LONGEST_PAUSE", 0.01)
    monkeypatch.setattr("nightwatch_data.link.HEARTBEAT_GRACE", 0.01)

    def silent(p):
        p.accept()
        stop.wait(4)

    ws = streams(silent)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.stream("pulse", tickers=["SPY"]) as sub:
                await receive(sub, "subscribed")
                assert (await receive(sub, "gap"))["reason"] == "heartbeat_timeout"
                await receive(sub, "subscribed")
                task = asyncio.create_task(sub.__anext__())
                await asyncio.sleep(0)
                await c.close()
                with pytest.raises(StopAsyncIteration):
                    await asyncio.wait_for(task, 1)

    try:
        asyncio.run(main())
    finally:
        stop.set()
    assert ws.connections == 2


def test_sync_reader_wakes_when_owner_exits(api, streams):
    stop = threading.Event()

    def idle(p):
        p.accept()
        stop.wait(4)

    streams(idle)
    c = Client("fake", base_url=api.url)
    try:
        with c.feed.subscribe("pulse", tickers=["SPY"]) as sub:
            assert next(sub)["type"] == "subscribed"
            result = []

            def wait():
                result.append(next(sub, None))

            thread = threading.Thread(target=wait, daemon=True)
            thread.start()
            c.close()
            thread.join(2)
            assert result == [None] and not thread.is_alive()
            with pytest.raises(NightwatchError, match="closed"):
                c.get("/v1/discover")
    finally:
        stop.set()
        c.close()
    assert not [t for t in threading.enumerate() if t.name == "nightwatch-feed"]
