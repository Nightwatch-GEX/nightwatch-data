"""Content time, session identity and partial completeness on real local sockets."""

import asyncio
import threading
from datetime import datetime, timedelta, timezone

import pytest

from nightwatch_data import AsyncClient, StreamError


def test_publication_and_heartbeat_do_not_refresh_old_or_unknown_market_data(api, streams):
    stop = threading.Event()
    now = datetime.now(timezone.utc)
    old = (now - timedelta(days=1)).isoformat()
    previous = "2026-11-24"
    next_session = "2026-11-25"

    def script(p):
        for _ in range(3):
            p.accept()
        for seq, state in [(1, "market-closed"), (7, "no-0dte")]:
            p.send(
                {
                    "channel": "pulse",
                    "type": "pulse",
                    "ticker": "SPY",
                    "seq": seq,
                    "data": {
                        "state": state,
                        "ticker": "SPY",
                        "session_date_et": previous,
                        "snapshot_at": now.isoformat(),
                        "strikes": [],
                    },
                }
            )
        for seq, ticker, source in [(1, "SPY", old), (9, "SPY", old), (10, "QQQ", None)]:
            p.send(
                {
                    "channel": "heatmap",
                    "type": "heatmap",
                    "ticker": ticker,
                    "metric": "gex",
                    "seq": seq,
                    "data": {
                        "ticker": ticker,
                        "session_date_et": next_session,
                        "generated_at": now.isoformat(),
                        "source_at": source,
                        "metric": "gex",
                    },
                }
            )
        premarket = {"ticker": "SPY", "reported_at": old, "price_usd": 222, "condition": 1}
        p.send({"channel": "stock-trades", "type": "data", "rows": [premarket, premarket]})
        p.ping()
        stop.wait(4)

    streams(script)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            feed = c.feed
            async with (
                feed.subscribe("pulse", tickers=["SPY"]) as a,
                feed.subscribe("heatmap", tickers=["SPY", "QQQ"]) as b,
                feed.subscribe("stock-trades", tickers=["SPY"]) as d,
            ):
                for sub in (a, b, d):
                    assert (await sub.__anext__())["type"] == "subscribed"
                for _ in range(2):
                    assert (await a.__anext__())["type"] == "pulse"
                for _ in range(3):
                    assert (await b.__anext__())["type"] == "heatmap"
                assert len((await d.__anext__())["rows"]) == 2
                while not feed.status()["subscriptions"][0]["last_heartbeat"]:
                    await asyncio.sleep(0.002)
                pulse = feed.latest("pulse", ticker="SPY")
                assert not pulse.usable and pulse.reason == "no-0dte" and pulse.source_at is None
                heat = feed.latest("heatmap", ticker="SPY", max_age=30)
                assert heat.reason == "stale" and heat.gaps == 0 and heat.age_seconds >= 86399
                assert feed.latest("heatmap", ticker="QQQ", max_age=30).reason == "source_unknown"
                view = c.agent().latest("stock-trades", ticker="SPY", max_age=5)
                assert not view["usable"] and view["reason"] == "stale"
                assert len(api.seen) == 1

    try:
        asyncio.run(asyncio.wait_for(main(), 4))
    finally:
        stop.set()


def test_interrupted_flow_change_resumes_only_last_confirmed_filter(api, streams, monkeypatch):
    stop = threading.Event()
    monkeypatch.setattr("nightwatch_data.link.LONGEST_PAUSE", 0.02)

    def first(p):
        p.accept()
        p.receive()
        p.end(1012)

    def resumed(p):
        p.accept()
        row = {"session_date": "2026-11-24", "aggregate_id": "order-1", "ticker": "SPXW", "contracts": 2}
        p.send(
            {
                "type": "flow",
                "channel": "flow",
                "rows": [row, dict(row, aggregate_id=None), dict(row, session_date="2026-11-25", contracts=5)],
            }
        )
        stop.wait(4)

    ws = streams(first, resumed)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.feed.subscribe("flow", filter={"tickers": ["SPXW"]}) as sub:
                assert (await sub.__anext__())["type"] == "subscribed"
                with pytest.raises(StreamError, match="interrupted"):
                    await sub.replace_filter({"tickers": ["SPX"]})
                assert (await sub.__anext__())["type"] == "gap"
                assert (await sub.__anext__())["type"] == "subscribed"
                assert len((await sub.__anext__())["rows"]) == 3
                assert [r["contracts"] for r in c.feed.flow_rows()] == [2, 5]
                assert c.feed.status()["flow_unkeyed"] == 1
                view = c.feed.latest("flow")
                assert view.gaps == 1 and not view.complete

    try:
        asyncio.run(asyncio.wait_for(main(), 4))
    finally:
        stop.set()
    assert [r["filter"]["tickers"] for r in ws.received if r["type"] == "subscribe"] == [["SPXW"], ["SPX"], ["SPXW"]]
