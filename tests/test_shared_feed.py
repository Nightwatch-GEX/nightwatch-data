import asyncio
import gzip
import json
import threading
from datetime import datetime, timedelta, timezone

import pytest

from nightwatch_data import AsyncClient, StreamError, __version__

SPX = "SPX290615C06000000"
SPXW = "SPXW290615C06000000"


def timestamp(seconds=0):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def pushed(peer, symbol="SPY", spot=600):
    peer.send(
        {
            "type": "pulse",
            "ticker": symbol,
            "seq": 1,
            "channel": "pulse",
            "data": {"ticker": symbol, "snapshot_at": timestamp(), "state": "fresh", "spot_usd": spot},
        }
    )


async def event(sub, kind):
    item = await asyncio.wait_for(sub.__anext__(), 2)
    assert item["type"] == kind, item
    return item


def test_shared_selection_and_precise_unsubscribe(api, streams):
    stop = threading.Event()

    def script(p):
        req = p.accept()
        assert req["tickers"] == ["SPY", "QQQ"]
        pushed(p)
        p.ping()
        second = p.accept()
        assert second["tickers"] == ["IWM"]
        pushed(p, "IWM")
        removed = p.receive()
        assert removed["type"] == "unsubscribe" and set(removed["tickers"]) == {"QQQ"}
        pushed(p, spot=602)
        stop.wait(4)

    ws = streams(script)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as api_client:
            feed = api_client.feed
            async with feed.subscribe("pulse", tickers=["spy", "SPY", "QQQ"]) as a:
                await event(a, "subscribed")
                first = await event(a, "pulse")
                first["data"]["spot_usd"] = 0
                snap = feed.latest("pulse", ticker="SPY")
                assert snap.usable and snap.data["spot_usd"] == 600 and snap.source_at is None
                assert feed.latest("pulse", ticker="SPY", max_age=1).reason == "source_unknown"
                assert not feed.latest("pulse", ticker="QQQ").usable
                async with feed.subscribe("pulse", tickers=["SPY", "IWM"]) as b:
                    assert (await event(b, "subscribed"))["tickers"] == ["SPY"]
                    assert (await event(b, "pulse"))["data"]["spot_usd"] == 600
                    assert (await event(b, "subscribed"))["tickers"] == ["IWM"]
                    await event(b, "pulse")
                    await a.close()
                    assert (await event(b, "pulse"))["data"]["spot_usd"] == 602
                    assert not feed.latest("pulse", ticker="QQQ").usable
                    assert feed.status()["connections"] == 1
                    assert api_client.agent().latest("pulse", ticker="SPY")["source"] == "local"
                    assert api_client.budget.usage.requests == 1

    try:
        asyncio.run(main())
    finally:
        stop.set()
    assert ws.connections == 1 and ws.agents == [f"nightwatch-data/{__version__}"]


def test_batches_duplicates_and_slow_reader_isolation(api, streams):
    stop = threading.Event()

    def burst(p):
        p.accept()
        old = timestamp(-20)
        for i in range(50):
            row = {"ticker": "BRK.B", "reported_at": timestamp(), "price_usd": i}
            p.send({"type": "data", "channel": "stock-trades", "rows": [row, row, {"ticker": "QQQ", "price_usd": 100}]})
        p.send(
            {
                "type": "data",
                "channel": "stock-trades",
                "rows": [{"ticker": "BRK.B", "reported_at": old, "price_usd": -1}],
            }
        )
        p.ping()
        stop.wait(5)

    ws = streams(burst)

    async def main():
        async with AsyncClient("test", base_url=api.url) as c:
            a = c.feed.subscribe("stock-trades", tickers=["BRKB"])
            b = c.feed.subscribe("stock-trades", tickers=["BRK.B"], queue_size=2)
            screen = c.feed.subscribe("stock-trades", tickers=["brk.b"], delivery="latest", queue_size=2)
            async with a, b, screen:
                await event(a, "subscribed")
                prices = []
                for _ in range(51):
                    prices.extend(row["price_usd"] for row in (await event(a, "data"))["rows"])
                assert prices == [p for p in range(50) for _ in range(2)] + [-1]
                assert c.feed.latest("stock-trades", ticker="BRKB").data["price_usd"] == 49
                assert b.status().closed and b.status().gaps == 1
                with pytest.raises(StreamError, match="too_slow"):
                    await b.__anext__()
                assert screen.status().coalesced == 49
                await event(screen, "subscribed")
                assert (await event(screen, "data"))["rows"][0]["price_usd"] == 49

    try:
        asyncio.run(main())
    finally:
        stop.set()
    assert ws.connections == 1


def test_disconnect_invalidates_then_resubscribes_only_remaining_keys(api, streams, monkeypatch):
    monkeypatch.setattr("nightwatch_data.link.LONGEST_PAUSE", 0.08)
    stop = threading.Event()
    resume = threading.Event()

    def first(p):
        req = p.receive()
        p.send(dict(req, type="subscribed", tickers=["SPY"]))
        p.send(dict(req, type="subscribe_rejected", tickers=["QQQ"], reason="limit"))
        pushed(p)
        resume.wait(5)
        p.end(1012)

    def second(p):
        req = p.accept()
        assert req["tickers"] == ["SPY"]
        pushed(p, spot=501)
        stop.wait(5)

    ws = streams(first, second)

    async def main():
        async with AsyncClient("local", base_url=api.url) as c:
            async with c.stream("pulse", tickers=["SPY", "QQQ"]) as sub:
                await event(sub, "subscribed")
                await event(sub, "subscribe_rejected")
                await event(sub, "pulse")
                resume.set()
                await event(sub, "gap")
                assert not c.feed.latest("pulse", ticker="SPY").usable
                await event(sub, "subscribed")
                await event(sub, "pulse")
                view = c.feed.latest("pulse", ticker="SPY")
                assert view.usable and not view.complete and view.gaps == 1
                assert view.data["spot_usd"] == 501
                assert c.feed.latest("pulse", ticker="QQQ").reason == "limit"

    try:
        asyncio.run(main())
    finally:
        stop.set()
    assert ws.connections == 2 and len(api.seen) == 1


def test_modes_expiry_and_gzip_heatmap(api, streams):
    stop = threading.Event()
    change = threading.Event()

    def script(p):
        a, b = [p.receive(), p.receive()]
        option, heat = sorted([a, b], key=lambda x: x["channel"], reverse=True)
        assert option["contracts"] == [SPXW, SPX]
        p.send(dict(option, type="subscribed", mode="live"))
        p.send(dict(heat, type="subscribed"))
        payload = {"ticker": "SPY", "metric": "vex", "source_at": timestamp(-180)}
        p.send(
            gzip.compress(
                json.dumps(
                    {
                        "type": "heatmap",
                        "channel": "heatmap",
                        "ticker": "SPY",
                        "metric": "vex",
                        "seq": 42,
                        "data": payload,
                    }
                ).encode()
            )
        )
        p.send(
            {
                "type": "data",
                "channel": "option-quotes",
                "mode": "live",
                "rows": [
                    {
                        "contract_symbol": SPXW,
                        "quoted_at": timestamp(-40),
                        "bid_usd": None,
                        "ask_usd": None,
                        "bid_size": 0,
                    },
                    {"contract_symbol": SPX, "quoted_at": timestamp(), "bid_usd": 10},
                ],
            }
        )
        change.wait(4)
        p.send(dict(option, type="subscribed", contracts=[SPXW], mode="snapshot"))
        p.send(
            {
                "type": "data",
                "channel": "option-quotes",
                "mode": "snapshot",
                "rows": [{"contract_symbol": SPXW, "quoted_at": timestamp(-30), "bid_usd": 2}],
            }
        )
        p.send(
            {"type": "unsubscribed", "channel": "option-quotes", "contracts": [SPX], "reason": "expired", "id": None}
        )
        stop.wait(4)

    streams(script)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            a = c.stream("option-quotes", contracts=["O:" + SPXW, SPX])
            b = c.stream("heatmap", tickers=["SPY"], metric="vex")
            async with a, b:
                await event(a, "subscribed")
                await event(b, "subscribed")
                await event(b, "heatmap")
                await event(a, "data")
                assert c.feed.latest("heatmap", ticker="SPY", metric="vex", max_age=5).reason == "stale"
                assert not c.feed.latest("heatmap", ticker="SPY").usable
                old = c.feed.latest("option-quotes", contract=SPXW, max_age=2)
                assert old.reason == "stale" and old.data["bid_size"] == 0 and old.data["ask_usd"] is None
                assert c.feed.latest("option-quotes", contract=SPX, require_live=True).data["bid_usd"] == 10
                change.set()
                await event(a, "subscribed")
                await event(a, "data")
                await event(a, "unsubscribed")
                assert c.feed.latest("option-quotes", contract=SPXW, require_live=True).reason == "snapshot"
                assert c.feed.latest("option-quotes", contract=SPX).reason == "expired"

    try:
        asyncio.run(main())
    finally:
        stop.set()


def test_terminal_close_does_not_steal_another_connection(api, streams):
    ws = streams(lambda p: p.end(4409))

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.stream("pulse", tickers=["SPY"]) as sub:
                with pytest.raises(StreamError, match="4409"):
                    await asyncio.wait_for(sub.__anext__(), 2)
                assert sub.status().reason == 4409

    asyncio.run(main())
    assert ws.connections == 1
