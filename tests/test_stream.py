import gzip
import json
import threading
import time

import pytest

from nightwatch_data import ApiError, Client, StreamError
from nightwatch_data import link as stream_module


def rows(*values):
    return {"type": "data", "channel": "stock-trades", "rows": [{"ticker": "SPY", "size": v} for v in values]}


def test_subscribes_answers_the_heartbeat_and_passes_messages_on(streams, client):
    def script(peer):
        peer.accept()
        peer.ping()
        peer.send({"type": "brand_new", "anything": 1})
        peer.send(gzip.compress(json.dumps(rows(1)).encode()))
        peer.receive(30)

    fake = streams(script)
    got = []
    for message in client.stream("stock-trades", tickers=["SPY"], future_option="x"):
        got.append(message)
        if message["type"] == "data":
            break
    assert [m["type"] for m in got] == ["subscribed", "brand_new", "data"]
    assert fake.received[0] == {
        "type": "subscribe", "id": "s1", "channel": "stock-trades", "tickers": ["SPY"], "future_option": "x",
    }  # fmt: skip
    assert fake.protocols == ["dataplus-v1, t0k3n"] and fake.compressed
    assert fake.agent.startswith("nightwatch-data/")


@pytest.mark.parametrize("code", [1008, 1011, 1012, 1013])
def test_reconnects_subscribes_again_and_reports_the_gap(streams, client, api, code):
    def first(peer):
        peer.accept()
        peer.accept()
        peer.send(rows(1))
        peer.end(code, "bye")

    def second(peer):
        peer.accept()
        peer.accept()
        peer.send(rows(2))
        peer.receive(30)

    fake = streams(first, second)
    got = []
    with client.stream("stock-trades", tickers=["SPY"]) as stream:
        stream.subscribe("index-price", tickers=["SPX"])
        for message in stream:
            got.append(message)
            if message == rows(2):
                break
    kinds = [m["type"] for m in got]
    assert kinds == ["subscribed", "subscribed", "data", "gap", "subscribed", "subscribed", "data"]
    gap = got[3]
    assert gap["disconnected_at"] <= gap["reconnected_at"] and str(code) in gap["reason"]
    assert [m["channel"] for m in fake.received[2:4]] == ["stock-trades", "index-price"]
    assert len(api.seen) == 1, "the token should be reused while it is valid"


@pytest.mark.parametrize("code", [1000, 4008, 4009, 4409, 4999])
def test_stops_when_reconnecting_does_not_help(streams, client, code):
    fake = streams(lambda peer: peer.end(code, "why"))
    with pytest.raises(StreamError, match="why") as caught:
        list(client.stream("stock-trades", tickers=["SPY"]))
    assert caught.value.code == code and fake.connections == 1


def test_a_refused_new_token_is_not_requested_forever(streams, client, api):
    fake = streams(lambda peer: peer.socket.close(4003, "access revoked"))
    fake_token = api.script["/v1/stream/token"][0]
    denied = (403, {}, {"error": {"code": "FORBIDDEN", "message": "no access"}})
    api.script["/v1/stream/token"] = [fake_token, denied]
    with pytest.raises(ApiError, match="FORBIDDEN"):
        list(client.stream("stock-trades", tickers=["SPY"]))
    assert fake.connections == 1


def test_handshake_refusals(streams, client, api):
    fake = streams(lambda peer: (peer.accept(), peer.receive(30)), refuse=[503, 503])
    assert next(iter(client.stream("flow")))["type"] == "subscribed"
    assert len(fake.protocols) == 3
    streams(lambda peer: None, refuse=[404])
    with Client("fixture", base_url=api.url) as other, pytest.raises(StreamError) as caught:
        list(other.stream("flow"))
    assert caught.value.code == 404


def test_gives_up_out_loud(streams, client):
    streams(lambda peer: peer.end(1013, "at capacity"))
    with pytest.raises(StreamError, match="at capacity") as caught:
        list(client.stream("flow", give_up_after=0.3))
    assert caught.value.code == "unreachable"


@pytest.mark.parametrize("hello", [True, False])
def test_a_long_lived_connection_may_drop_without_giving_up(streams, client, monkeypatch, hello):
    monkeypatch.setattr(stream_module, "STABLE_AFTER", 0.2)

    def first(peer):
        peer.accept()
        time.sleep(0.5)
        peer.end(1013, "refresh")

    streams(first, lambda peer: (peer.accept(), peer.receive(30)), hello=hello)
    got = []
    for message in client.stream("flow", give_up_after=0.3):
        got.append(message["type"])
        if len(got) == 3:
            break
    assert got == ["subscribed", "gap", "subscribed"]


def test_a_connection_that_goes_quiet_is_replaced(streams, client, monkeypatch):
    monkeypatch.setattr(stream_module, "HEARTBEAT_GRACE", 0.3)
    quiet = threading.Event()

    def first(peer):
        peer.accept()
        quiet.wait(5)  # Connected, but neither data nor heartbeat arrives.

    fake = streams(first, lambda peer: (peer.accept(), peer.receive(30)))
    for message in client.stream("flow"):
        if message["type"] == "gap":
            assert "heartbeat" in message["reason"]
            break
    quiet.set()
    assert fake.connections == 2


def test_a_rejected_subscription_raises_unless_others_remain(streams, client):
    def script(peer):
        first = peer.receive()
        peer.send({**first, "type": "subscribed", "contracts": ["GOOD"]})
        peer.send({**first, "type": "subscribe_rejected", "contracts": ["OLD"], "reason": "invalid"})
        peer.end(1012)

    def second(peer):
        peer.send({**peer.receive(), "type": "subscribe_rejected", "contracts": ["GOOD"], "reason": "invalid"})
        peer.receive(30)

    fake = streams(script, second)
    with pytest.raises(StreamError, match="GOOD") as caught:
        list(client.stream("option-quotes", contracts=["good", "old"]))
    assert caught.value.code == "invalid"
    assert fake.received[1]["contracts"] == ["good"], "the rejected contract must not be requested again"


def test_a_closed_market_is_asked_for_again_on_the_same_connection(streams, client, monkeypatch):
    monkeypatch.setattr("nightwatch_data.channels.ASK_AGAIN_EVERY", 0)

    def script(peer):
        first = peer.receive()
        for product in first["products"]:
            peer.send(
                dict(first, type="subscribed", products=[product], product=product, contract_symbol=product + "Z6")
            )
        gone = {"type": "unsubscribed", "id": None, "channel": first["channel"], "products": ["CL"], "product": "CL"}
        peer.send({**gone, "reason": "unavailable"})
        peer.send({"type": "ping"})
        again = [peer.receive(), peer.receive()]
        request = next(m for m in again if m["type"] == "subscribe")
        assert request["products"] == ["CL"]
        peer.send({**request, "type": "subscribe_rejected", "reason": "unavailable"})
        peer.send({"type": "ping"})
        retry = next(m for m in [peer.receive(), peer.receive()] if m["type"] == "subscribe")
        peer.send(dict(retry, type="subscribed", product="CL", contract_symbol="CLZ6"))
        peer.ping()
        peer.send({"type": "data", "channel": "futures-trades", "rows": [{"product": "CL", "contract_symbol": "CLZ6"}]})
        peer.receive(30)

    fake = streams(script)
    got = []
    for message in client.stream("futures-trades", products=["ES", "CL"]):
        got.append(message["type"])
        if message["type"] == "data":
            break
    assert got == ["subscribed", "subscribed", "unsubscribed", "subscribed", "data"], "repeated refusals are not news"
    assert fake.connections == 1
    assert [m["type"] for m in fake.received].count("subscribe") == 3, "it must stop asking once it is back"


def test_an_invalid_request_raises(streams, client):
    streams(lambda peer: (peer.receive(), peer.send({"type": "error", "id": "s1", "code": "invalid_message"})))
    with pytest.raises(StreamError, match="invalid_message"):
        list(client.stream("flow", filter={"tickers": ["SPY"]}))


def test_a_new_filter_replaces_the_old_one(streams, client):
    def first(peer):
        peer.accept()
        peer.accept()
        peer.end(1012)

    update = {"type": "flow", "channel": "flow", "rows": [{"ticker": "QQQ"}]}
    fake = streams(first, lambda peer: (peer.accept(), peer.send(update), peer.receive(30)))
    stream = client.stream("flow", filter={"tickers": ["SPY"]})
    for message in stream:
        if message["type"] == "subscribed" and message["id"] == "s1":
            stream.subscribe("flow", filter={"tickers": ["QQQ"]})
        if message["type"] == "flow":
            break
    filters = [m["filter"]["tickers"] for m in fake.received if m["type"] == "subscribe"]
    assert filters == [["SPY"], ["QQQ"], ["QQQ"]]


def test_slow_handling_keeps_the_heartbeat_but_ends_with_an_error(streams, client):
    answered = threading.Event()

    def script(peer):
        peer.accept()
        peer.send(rows(1))
        peer.ping()
        answered.set()
        while True:
            peer.send(rows(2))
            time.sleep(0.02)

    streams(script)
    with pytest.raises(StreamError, match="discarded") as caught:
        for message in client.stream("stock-trades", tickers=["SPY"], max_lag=0.2):
            if message["type"] == "data":
                assert answered.wait(3), "the heartbeat must not depend on this loop"
                time.sleep(0.6)
    assert caught.value.code == "too_slow"


def test_two_iterators_and_the_shared_feed_use_one_socket(streams, client, api):
    ready = threading.Event()

    def script(peer):
        peer.accept()
        peer.accept()
        if ready.wait(3):
            peer.send(dict(rows(7), rows=[{"ticker": "SPY", "size": 7}, {"ticker": "QQQ", "size": 9}]))
            released = peer.receive()
            assert released["type"] == "unsubscribe" and released["tickers"] == ["QQQ"]
            peer.send(rows(11))
            peer.receive(5)

    fake = streams(script)
    with client.stream("stock-trades", tickers=["SPY"]) as a, client.stream("stock-trades", tickers=["QQQ"]) as b:
        left, right = iter(a), iter(b)
        assert next(left)["tickers"] == ["SPY"]
        assert next(right)["tickers"] == ["QQQ"]
        with client.feed.subscribe("stock-trades", tickers=["SPY"]) as c:
            assert next(c)["tickers"] == ["SPY"]
            ready.set()
            assert next(left) == next(c) == rows(7)
            assert next(right)["rows"] == [{"ticker": "QQQ", "size": 9}]
            b.close()
            assert next(left) == next(c) == rows(11)
        assert fake.connections == len(api.seen) == 1


def test_channels_on_different_addresses(streams, client, api):
    fake = streams(lambda peer: (peer.accept(), peer.receive(30)))
    token = api.script["/v1/stream/token"][0][2]["data"]
    token.update(url="ws://127.0.0.1:1/unused", flow_url="ws://127.0.0.1:1/unused", channels={"next-thing": fake.url})
    stream = client.stream("next-thing")
    with stream:
        reader = iter(stream)
        assert next(reader)["channel"] == "next-thing"
        with pytest.raises(ValueError, match="different connection"):
            stream.subscribe("stock-trades", tickers=["SPY"])
    with pytest.raises(ValueError, match="different connections"):
        list(client.stream("next-thing").subscribe("stock-trades", tickers=["SPY"]))
