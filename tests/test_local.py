import asyncio
import json
import subprocess
import sys
import threading

import httpx
import pytest
from server import TOKEN, FakeStream
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from nightwatch_data import AsyncClient, Client, StreamError

CHILD = """
import json,sys,urllib.request
from websockets.sync.client import connect
http,ws,token=json.loads(sys.stdin.readline())
req=urllib.request.Request(http,headers={"Authorization":"Bearer "+token})
with urllib.request.urlopen(req,timeout=2) as r:
    state = json.load(r)
    assert r.headers["Cache-Control"]=="no-store"
with connect(ws,proxy=None,open_timeout=3) as sock:
    sock.send(token)
    ack=json.loads(sock.recv(timeout=3))
    pulse=json.loads(sock.recv(timeout=3))
    sock.send(json.dumps({"type":"subscribe","channel":"pulse","tickers":["IWM"]}))
    print(json.dumps([state,ack,pulse]))
"""


def held(stop):
    def script(p):
        p.accept()
        p.send(
            {
                "type": "pulse",
                "channel": "pulse",
                "ticker": "SPY",
                "data": {"state": "fresh", "ticker": "SPY", "spot_usd": 501},
            }
        )
        p.ping()
        stop.wait(8)

    return script


def test_multiple_processes_one_connection(api, streams):
    stop = threading.Event()
    ws = streams(held(stop))
    try:
        with Client("private-example", base_url=api.url) as client:
            assert client.feed.latest("pulse", ticker="SPY").reason == "not_subscribed"
            assert client.feed.status()["connections"] == 0 and not api.seen
            with client.feed.subscribe("pulse", tickers=["SPY"]) as sub:
                assert next(sub)["type"] == "subscribed"
                assert next(sub)["type"] == "pulse"
                with client.feed.serve_local("pulse", tickers=["SPY"]) as server:
                    proc = subprocess.run(
                        [sys.executable, "-I", "-B", "-c", CHILD],
                        input=json.dumps([server.http_url, server.ws_url, server.token]) + "\n",
                        capture_output=True,
                        text=True,
                        timeout=8,
                    )
                    assert not proc.returncode, proc.stderr
                    state, ack, pulse = json.loads(proc.stdout)
                    assert state["items"]["SPY"]["data"]["spot_usd"] == 501
                    assert ack["tickers"] == ["SPY"] and pulse["ticker"] == "SPY"
                    assert all(s not in proc.stdout for s in [server.token, "private-example", TOKEN["token"], "IWM"])
                    assert client.feed.status()["connections"] == 1
                    assert len(api.seen) == 1 and ws.connections == 1
                    assert [r["tickers"] for r in ws.received if r["type"] == "subscribe"] == [["SPY"]]
                assert client.feed.latest("pulse", ticker="SPY").usable
        assert not [t for t in threading.enumerate() if t.name == "nightwatch-feed"]
    finally:
        stop.set()


def test_local_authorization_and_scope(api, streams):
    stop = threading.Event()
    streams(held(stop))

    async def main():
        async with AsyncClient("private-example", base_url=api.url) as c:
            with pytest.raises(ValueError):
                c.feed.serve_local("pulse", tickers=["SPY"], origins=["https://foreign.example"])
            async with c.feed.serve_local("pulse", tickers=["SPY"], origins=["http://localhost:3210"]) as local:
                async with httpx.AsyncClient(trust_env=False) as browser:
                    assert (await browser.get(local.http_url)).status_code == 401
                    auth = {"Authorization": "Bearer " + local.token}
                    assert (await browser.get(local.http_url + "?token=x", headers=auth)).status_code == 404
                    assert (await browser.get(local.http_url, headers={**auth, "Host": "other"})).status_code == 403
                    assert (await browser.get(local.http_url, headers={**auth, "Origin": "null"})).status_code == 403
                with pytest.raises(InvalidStatus):
                    async with connect(local.ws_url, origin="https://foreign.example", proxy=None):
                        pass
                async with connect(local.ws_url, proxy=None) as peer:
                    await peer.send("wrong")
                    with pytest.raises(ConnectionClosed) as denied:
                        await peer.recv()
                    assert denied.value.rcvd.code == 4401
                async with connect(local.ws_url, origin="http://localhost:3210", proxy=None) as peer:
                    await peer.send(local.token)
                    assert json.loads(await asyncio.wait_for(peer.recv(), 2))["type"] == "subscribed"
                    assert json.loads(await asyncio.wait_for(peer.recv(), 2))["type"] == "pulse"
            assert not local.token

    try:
        asyncio.run(main())
    finally:
        stop.set()


def test_flow_scope_replacement_and_isolation(api):
    stop = threading.Event()
    again = threading.Event()

    def regular(p):
        p.accept()
        p.send({"type": "pulse", "channel": "pulse", "ticker": "SPY", "data": {"ticker": "SPY", "state": "fresh"}})
        stop.wait(6)

    def stream(p):
        req = p.accept()
        assert req["filter"] == {"tickers": ["SPXW"]}
        initial = {"ticker": "SPXW", "session_date": "2026-12-22", "aggregate_id": "abc", "contracts": 12}
        p.send(
            {
                "type": "flow",
                "channel": "flow",
                "rows": [initial, dict(initial, contracts=2), dict(initial, session_date="2026-12-23")],
            }
        )
        denied = p.receive()
        p.send({"type": "error", "code": "invalid_message", "id": denied["id"]})
        req = p.accept()
        assert req["filter"] == {"tickers": ["SPX"]}
        p.send({"type": "flow", "channel": "flow", "rows": [dict(initial, ticker="SPX")]})
        again.wait(5)
        p.send({"type": "resync", "channel": "flow"})
        stop.wait(6)

    quotes = FakeStream(regular)
    flow = FakeStream(stream)
    api.script["/v1/stream/token"] = [(200, {}, {"data": dict(TOKEN, url=quotes.url, flow_url=flow.url)})]

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            a = c.feed.subscribe("pulse", tickers=["SPY"])
            b = c.feed.subscribe("flow", filter={"tickers": ["SPXW"]})
            async with a, b:
                assert (await a.__anext__())["type"] == "subscribed"
                assert (await a.__anext__())["type"] == "pulse"
                assert (await b.__anext__())["type"] == "subscribed"
                assert (await b.__anext__())["type"] == "flow"
                assert len(c.feed.flow_rows()) == 2
                assert len(c.feed.flow_rows(lambda x: x["contracts"] > 10)) == 1
                assert c.feed.status()["connections"] == 2 and len(api.seen) == 1
                with pytest.raises(ValueError, match="shared filter"):
                    async with c.feed.subscribe("flow"):
                        pass
                with pytest.raises(StreamError, match="invalid_message"):
                    await b.replace_filter({"tickers": ["XYZ"]})
                assert len(c.feed.flow_rows()) == 2
                await b.replace_filter({"tickers": ["SPX"]})
                assert (await b.__anext__())["type"] == "subscribed"
                assert (await b.__anext__())["type"] == "flow"
                assert [r["ticker"] for r in c.feed.flow_rows()] == ["SPX"]
                again.set()
                assert (await b.__anext__())["type"] == "resync"
                assert c.feed.latest("flow").reason == "resync" and c.feed.flow_rows() == []
                assert c.feed.latest("pulse", ticker="SPY").usable

    try:
        asyncio.run(asyncio.wait_for(main(), 6))
    finally:
        stop.set()
        quotes.close()
        flow.close()


def test_dashboard_multiple_channels_and_scoped_rejection(api, streams):
    stop = threading.Event()
    next_tick = threading.Event()

    def script(p):
        requests = {r["channel"]: r for r in [p.receive(), p.receive(), p.receive()]}
        p.send(dict(requests["pulse"], type="subscribed"))
        p.send(dict(requests["heatmap"], type="subscribe_rejected", reason="restricted"))
        p.send(dict(requests["index-price"], type="subscribed"))
        p.send(
            {
                "type": "pulse",
                "channel": "pulse",
                "ticker": "SPY",
                "seq": 1,
                "data": {"ticker": "SPY", "state": "fresh"},
            }
        )
        next_tick.wait(4)
        p.send({"type": "data", "channel": "index-price", "rows": [{"ticker": "SPX", "index_points": 501}]})
        stop.wait(4)

    ws = streams(script)
    scopes = [
        {"channel": "pulse", "tickers": ["SPY"]},
        {"channel": "heatmap", "tickers": ["SPY"], "metric": "vex"},
        {"channel": "index-price", "tickers": ["SPX"]},
    ]

    async def main():
        async with AsyncClient("local-key", base_url=api.url) as c:
            with pytest.raises(ValueError, match="Group selectors"):
                c.feed.serve_local(scopes + scopes)
            async with c.feed.serve_local(scopes) as local:
                async with connect(local.ws_url, proxy=None) as socket:
                    await socket.send(local.token)
                    found = set()
                    while len(found) < 4:
                        message = json.loads(await socket.recv())
                        if message["type"] == "subscribe_rejected":
                            continue
                        if message["type"] == "error":
                            assert message["code"] == "restricted" and message["metric"] == "vex"
                        found.add((message["channel"], message["type"]))
                    assert found == {
                        ("pulse", "subscribed"),
                        ("index-price", "subscribed"),
                        ("heatmap", "error"),
                        ("pulse", "pulse"),
                    }
                    next_tick.set()
                    assert json.loads(await socket.recv())["rows"][0]["ticker"] == "SPX"
                    async with httpx.AsyncClient(trust_env=False) as reader:
                        response = await reader.get(local.http_url, headers={"Authorization": "Bearer " + local.token})
                        results = {s["channel"]: s for s in response.json()["channels"]}
                        assert results["index-price"]["items"]["SPX"]["usable"]
                        assert results["heatmap"]["items"] == {} and results["heatmap"]["error"] == "restricted"
                        assert "local-key" not in response.text and local.token not in response.text
            assert c.feed.status()["subscriptions"] == []

    try:
        asyncio.run(asyncio.wait_for(main(), 5))
    finally:
        next_tick.set()
        stop.set()
    assert len(api.seen) == ws.connections == 1
    assert len([m for m in ws.received if m["type"] == "subscribe"]) == 3


def test_late_local_peer_sees_terminal_reason_without_new_subscription(api, streams):
    def reject(p):
        req = p.receive()
        p.send(dict(req, type="subscribe_rejected", reason="restricted"))

    ws = streams(reject)

    async def main():
        async with AsyncClient("fake", base_url=api.url) as c:
            async with c.feed.serve_local("pulse", tickers=["SPY"]) as local:
                while c.feed.status()["subscriptions"]:
                    await asyncio.sleep(0.005)
                async with httpx.AsyncClient(trust_env=False) as native:
                    reply = await native.get(local.http_url, headers={"Authorization": "Bearer " + local.token})
                    assert reply.status_code == 503 and reply.json()["error"] == "restricted"
                async with connect(local.ws_url, proxy=None) as peer:
                    await peer.send(local.token)
                    assert json.loads(await peer.recv()) == {"type": "error", "channel": "pulse", "code": "restricted"}
                    with pytest.raises(ConnectionClosed) as closed:
                        await peer.recv()
                    assert closed.value.rcvd.code == 1013

    asyncio.run(asyncio.wait_for(main(), 5))
    assert ws.connections == len(api.seen) == 1
