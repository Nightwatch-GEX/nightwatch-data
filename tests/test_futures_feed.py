"""Real sockets. A product follows its confirmed contract, a dated selector never follows a roll."""

import asyncio
import json
import threading

import httpx
import pytest
from websockets.asyncio.client import connect

from nightwatch_data import AsyncClient, StreamError

TRADES = "futures-trades"
CHANNELS = [TRADES, "futures-definitions", "futures-status", "futures-statistics"]
NEW = "2026-09-18T18:30:00.123456789Z"
OLD = "2026-09-18T18:30:00.123456788Z"


def sample(symbol="ESZ6", stamp=NEW):
    return {"product": "ES", "contract_symbol": symbol, "event_at": stamp, "received_at": NEW}


def data(*rows, channel=TRADES):
    return {"type": "data", "channel": channel, "rows": list(rows)}


def confirm(req, symbol="ESZ6"):
    return dict(req, type="subscribed", product="ES", contract_symbol=symbol)


async def receive(reader, kind):
    event = await asyncio.wait_for(reader.__anext__(), 3)
    assert event["type"] == kind, event
    return event


@pytest.mark.parametrize("channel", CHANNELS)
def test_overlapping_selectors_confirmed_once_per_wire_row(api, streams, channel):
    send = threading.Event()
    new = sample()
    rows = [new, new, sample(stamp=OLD)]

    def script(peer):
        products, contracts = peer.receive(), peer.receive()
        peer.send(data(new, channel=channel))
        peer.send(confirm(products, "NQZ6"))  # Mismatched mapping is not permission to route.
        peer.send(data(new, channel=channel))
        peer.send(confirm(products))
        peer.send(confirm(contracts))
        if send.wait(4):
            peer.send(data(sample("ESH7"), *rows, channel=channel))
            peer.receive(5)

    fake = streams(script)

    async def main():
        async with AsyncClient("fixture", base_url=api.url) as c:
            async with c.feed.subscribe(channel, products=["es"], contracts=["esz6"]) as both:
                assert (await receive(both, "subscribed"))["products"] == ["ES"]
                assert (await receive(both, "subscribed"))["contracts"] == ["ESZ6"]
                async with c.stream(channel, products=["ES"]) as root, c.stream(channel, contracts=["ESZ6"]) as dated:
                    assert (await receive(root, "subscribed"))["contract_symbol"] == "ESZ6"
                    assert (await receive(dated, "subscribed"))["product"] == "ES"
                    send.set()
                    for reader in (both, root, dated):
                        assert (await receive(reader, "data"))["rows"] == rows
                    latest = c.feed.latest(channel, product="ES")
                    assert latest.source_at == NEW and latest.age_seconds is not None
                    assert latest.complete and latest.data == new
                    assert c.feed.latest(channel, contract="ESZ6").data == new
                    assert all(r["contract_symbol"] == "ESZ6" for r in c.feed.status()["subscriptions"])

    asyncio.run(main())
    first, second = fake.received[:2]
    assert first["products"] == ["ES"] and "contracts" not in first
    assert second["contracts"] == ["ESZ6"] and "products" not in second
    assert fake.connections == len(api.seen) == 1


def test_withdrawal_and_stale_confirmation_do_not_rebind_the_contract(api, streams, monkeypatch):
    monkeypatch.setattr("nightwatch_data.channels.ASK_AGAIN_EVERY", 0)
    resume = threading.Event()

    def script(peer):
        product = peer.receive()
        peer.send(confirm(product))
        peer.send(confirm(peer.receive()))
        peer.send(data(sample()))
        peer.send({"type": "unsubscribed", "channel": TRADES, "id": None, "reason": "unavailable", "products": ["ES"]})
        if resume.wait(4):
            peer.ping()
            retry = peer.receive()
            peer.send(confirm(product))
            peer.send(data(sample()))
            peer.send(confirm(retry, "ESH7"))
            peer.send(data(sample(), sample("ESH7")))
            peer.receive(5)

    fake = streams(script)

    async def main():
        async with AsyncClient("fixture", base_url=api.url) as c:
            async with c.stream(TRADES, products=["ES"]) as root, c.stream(TRADES, contracts=["ESZ6"]) as dated:
                for reader in (root, dated):
                    await receive(reader, "subscribed")
                    await receive(reader, "data")
                assert (await receive(root, "unsubscribed"))["reason"] == "unavailable"
                assert c.feed.latest(TRADES, product="ES").data is None
                assert c.feed.latest(TRADES, contract="ESZ6").usable
                resume.set()
                assert (await receive(root, "subscribed"))["contract_symbol"] == "ESH7"
                assert (await receive(root, "data"))["rows"] == [sample("ESH7")]
                for _ in range(2):
                    assert (await receive(dated, "data"))["rows"] == [sample()]
                main = c.feed.latest(TRADES, product="ES")
                assert main.gaps == 1 and not main.complete and main.usable
                assert c.feed.latest(TRADES, contract="ESZ6").complete

    asyncio.run(main())
    assert [m["products"] for m in fake.received if "products" in m] == [["ES"], ["ES"]]
    assert len([m for m in fake.received if m["type"] == "subscribe" and "contracts" in m]) == 1


def test_local_futures_scope_and_no_receipt_time_fallback(api, streams):
    send = threading.Event()

    def script(peer):
        peer.send(confirm(peer.receive()))
        if send.wait(4):
            peer.send(data(sample(stamp=None), sample("ESH7")))
            peer.receive(5)

    streams(script)

    async def main():
        async with AsyncClient("fixture", base_url=api.url) as c:
            async with c.feed.serve_local(TRADES, products=["ES"]) as local:
                async with connect(local.ws_url, proxy=None) as socket:
                    await socket.send(local.token)
                    assert json.loads(await asyncio.wait_for(socket.recv(), 3))["contract_symbol"] == "ESZ6"
                    send.set()
                    assert json.loads(await asyncio.wait_for(socket.recv(), 3))["rows"] == [sample(stamp=None)]
                    assert c.feed.latest(TRADES, product="ES", max_age=3).reason == "source_unknown"
                    async with httpx.AsyncClient(trust_env=False) as browser:
                        state = await browser.get(local.http_url, headers={"Authorization": "Bearer " + local.token})
                        assert state.json()["items"]["ES"]["data"] == sample(stamp=None)

    asyncio.run(main())


def test_new_product_uses_the_servers_mapping_and_refusal(client, streams):
    # A fictional listing that wasn't in the REST catalog when the SDK shipped.
    row = dict(sample("X2QH27"), product="X2Q")

    def script(peer):
        products, contracts = peer.receive(), peer.receive()
        assert products["products"] == ["X2Q", "UNLISTED"]
        assert contracts["contracts"] == ["X2QH27"]
        peer.send(dict(products, type="subscribe_rejected", products=["UNLISTED"], reason="invalid"))
        peer.send(dict(products, type="subscribed", products=["X2Q"], product="X2Q", contract_symbol="X2QH27"))
        peer.send(dict(contracts, type="subscribed", product="X2Q", contract_symbol="X2QH27"))
        peer.send(data(row, sample()))
        peer.receive(5)

    streams(script)
    with client.feed.subscribe(TRADES, products=["x2q", "unlisted"], contracts=["x2qh27"]) as reader:
        assert next(reader)["reason"] == "invalid"
        assert next(reader)["products"] == ["X2Q"]
        assert next(reader)["contracts"] == ["X2QH27"]
        assert next(reader)["rows"] == [row]
        assert client.feed.latest(TRADES, product="X2Q").data == row
        assert not client.feed.latest(TRADES, product="UNLISTED").usable


def test_rejected_contract_and_malformed_inputs(client, streams):
    for bad in (
        {"tickers": ["ES"]},
        {"contracts": ["ES"]},
        {"products": ["ESZ6"]},
        {"products": ["ES/CL"]},
        {"products": ["123"]},
        {"contracts": ["ESZ"]},
        {},
    ):
        with pytest.raises(ValueError):
            client.feed.subscribe(TRADES, **bad)
    with pytest.raises(ValueError):
        client.feed.subscribe("pulse", products=["ES"])
    streams(lambda p: (p.send(dict(p.receive(), type="subscribe_rejected", reason="not_found")), p.receive(4)))
    with client.feed.subscribe(TRADES, contracts=["ESH27"]) as sub:
        assert next(sub)["reason"] == "not_found"
        with pytest.raises(StreamError, match="not_found"):
            next(sub)
