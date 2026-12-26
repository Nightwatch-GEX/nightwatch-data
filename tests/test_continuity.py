"""Exercise reconnect, partial confirmations and throttling with real local sockets."""

import threading
import time
from datetime import datetime

import pytest

from nightwatch_data import ApiError, Client, StreamError, __version__
from nightwatch_data import link as stream_module


def test_silence_first_ack_and_pending_selectors_are_distinct(api, streams, client, monkeypatch):
    monkeypatch.setattr(stream_module, "HEARTBEAT_GRACE", 0.05)
    resume = threading.Event()

    def first(peer):
        peer.accept()
        peer.accept()
        peer.send({"type": "data", "channel": "stock-trades", "rows": [{"ticker": "SPY", "size": 1}]})
        # Do not close or send another message. Let the SDK detect the silence.
        peer.receive(5)

    def second(peer):
        stocks = peer.receive()
        index = peer.receive()
        peer.send({**stocks, "type": "subscribed", "tickers": ["SPY"]})
        if resume.wait(3):
            peer.send({**stocks, "type": "subscribed", "tickers": ["QQQ"]})
            peer.send({**index, "type": "subscribed"})
            peer.receive(5)

    fake = streams(first, second)
    with client.stream("stock-trades", tickers=["SPY", "QQQ"]) as stream:
        stream.subscribe("index-price", tickers=["SPX"], future_option="private")
        events = iter(stream)
        assert [next(events)["type"] for _ in range(3)] == ["subscribed", "subscribed", "data"]
        gap = next(events)
        assert gap["type"] == "gap" and "heartbeat" in gap["reason"]
        received = datetime.fromisoformat(gap["last_data_received_at"]["stock-trades"])
        detected = datetime.fromisoformat(gap["disconnected_at"])
        assert received < detected <= datetime.fromisoformat(gap["reconnected_at"])
        assert gap["pending"] == [
            {"channel": "stock-trades", "id": "s1", "tickers": ["QQQ"]},
            {"channel": "index-price", "id": "s2", "tickers": ["SPX"]},
        ]
        assert next(events)["tickers"] == ["SPY"]
        resume.set()
        assert next(events)["tickers"] == ["QQQ"]
        assert next(events)["tickers"] == ["SPX"]
    expected = f"nightwatch-data/{__version__}"
    assert fake.agents == [expected, expected]
    assert [(item[0], item[1], item[2]["User-Agent"]) for item in api.seen] == [("POST", "/v1/stream/token", expected)]


def test_original_spelling_retried_only_for_refused_alias(streams, client, monkeypatch):
    monkeypatch.setattr("nightwatch_data.channels.ASK_AGAIN_EVERY", 0)

    def script(peer):
        request = peer.receive()
        peer.send({**request, "type": "subscribed", "tickers": ["SPY"]})
        peer.send({**request, "type": "subscribe_rejected", "reason": "unavailable", "tickers": ["BRK.B"]})
        peer.ping()
        retry = peer.receive()
        peer.send({**retry, "type": "subscribed", "tickers": ["BRK.B"]})
        peer.ping()
        peer.send({"type": "data", "channel": "stock-trades", "rows": [{"ticker": "SPY", "size": 1}]})
        peer.receive(5)

    fake = streams(script)
    with client.stream("stock-trades", tickers=["BRKB", "SPY"], give_up_after=1) as stream:
        events = iter(stream)
        assert [next(events)["type"] for _ in range(4)] == ["subscribed", "subscribe_rejected", "subscribed", "data"]
    subs = [req for req in fake.received if req["type"] == "subscribe"]
    assert [req["tickers"] for req in subs] == [["BRKB", "SPY"], ["BRKB"]]
    assert subs[0]["id"] != subs[1]["id"], "delayed confirmations must not restore a previous request"


def test_unsubscribe_and_withdrawal_match_only_the_named_metric(streams, client):
    def first(peer):
        peer.accept()
        peer.accept()
        req = peer.receive()
        peer.send({**req, "type": "unsubscribed"})
        peer.send(
            {
                "type": "unsubscribed",
                "id": None,
                "channel": "heatmap",
                "metric": "vex",
                "tickers": ["QQQ"],
                "reason": "restricted",
            }
        )
        peer.end(1012)

    def second(peer):
        peer.accept()
        peer.accept()
        peer.receive(5)

    fake = streams(first, second)
    with client.stream("heatmap", tickers=["SPY", "QQQ"]) as stream:
        stream.subscribe("heatmap", tickers=["SPY", "QQQ"], metric="vex")
        events = iter(stream)
        assert [next(events)["type"] for _ in range(2)] == ["subscribed", "subscribed"]
        stream.unsubscribe("heatmap", tickers=["SPY"])
        assert [next(events)["type"] for _ in range(5)] == [
            "unsubscribed",
            "unsubscribed",
            "gap",
            "subscribed",
            "subscribed",
        ]
    # Leaving the block releases both selections, which the server may or may not still read.
    replayed = [(req["id"], req["tickers"]) for req in fake.received[3:] if req["type"] == "subscribe"]
    assert replayed == [("s1", ["QQQ"]), ("s2", ["SPY"])]


def test_a_bad_lowercase_ticker_does_not_remove_valid_uppercase(streams, client):
    def first(peer):
        request = peer.receive()
        peer.send({**request, "type": "subscribed", "tickers": ["SPY"]})
        peer.send({**request, "type": "subscribe_rejected", "reason": "invalid", "tickers": ["spy"]})
        peer.end(1012)

    fake = streams(first, lambda peer: (peer.accept(), peer.receive(5)))
    with client.stream("heatmap", tickers=["SPY", "spy"]) as stream:
        events = iter(stream)
        assert [next(events)["type"] for _ in range(4)] == ["subscribed", "subscribe_rejected", "gap", "subscribed"]
    assert fake.received[1]["tickers"] == ["SPY"]


def test_expired_option_is_removed_while_valid_sibling_survives(streams, client):
    def first(peer):
        peer.accept()
        peer.send(
            {
                "type": "unsubscribed",
                "id": None,
                "channel": "option-quotes",
                "contracts": ["SPXW260918C06850000"],
                "reason": "expired",
            }
        )
        peer.end(1012)

    fake = streams(first, lambda peer: (peer.accept(), peer.receive(5)))
    with client.stream("option-quotes", contracts=["spxw260918c06850000", "SPX260918C06850000"]) as stream:
        events = iter(stream)
        assert [next(events)["type"] for _ in range(4)] == ["subscribed", "unsubscribed", "gap", "subscribed"]
    assert fake.received[1]["contracts"] == ["SPX260918C06850000"]


def test_token_renewal_stops_at_server_delay_after_a_disconnect(streams, api):
    fake = streams(lambda peer: (peer.accept(), peer.end(4001, "expired")))
    path = "/v1/stream/token"
    api.script[path].append((429, {"Retry-After": "60"}, {"error": {"code": "RATE_LIMITED"}}))
    with Client("fixture", base_url=api.url, max_wait=0) as client, pytest.raises(ApiError) as caught:
        list(client.stream("stock-trades", tickers=["SPY"], give_up_after=0.4))
    assert caught.value.retry_after == 60
    assert fake.connections == 1
    assert [(req[1], req[2]["User-Agent"]) for req in api.seen] == [(path, f"nightwatch-data/{__version__}")] * 2


def test_whole_request_refused_does_not_replay_another_id(streams, client):
    def first(peer):
        peer.accept()
        req = peer.receive()
        peer.send({"type": "subscribe_rejected", "channel": "stock-trades", "reason": "limit", "id": req["id"]})
        peer.end(1012)

    fake = streams(first, lambda peer: (peer.accept(), peer.end(4008)))
    with client.stream("stock-trades", tickers=["SPY"]) as stream:
        stream.subscribe("stock-trades", tickers=["SPY", "QQQ"])
        with pytest.raises(StreamError) as caught:
            list(stream)
    assert caught.value.code == 4008
    assert fake.received[2] == fake.received[0]


@pytest.mark.parametrize("channel", ["flow", "heatmap", "pulse"])
def test_channel_specific_data_frames_have_a_receipt_time(streams, client, channel):
    frame = {"type": channel, "channel": channel}
    if channel == "flow":
        frame["rows"] = [{"aggregate_id": "r1"}]
    else:
        frame.update(ticker="SPY", seq=1, data={"value": 1})

    def first(peer):
        peer.accept()
        peer.send(frame)
        peer.end(1012)

    streams(first, lambda peer: (peer.accept(), peer.receive(5)))
    conditions = {} if channel == "flow" else {"tickers": ["SPY"]}
    with client.stream(channel, **conditions) as stream:
        events = iter(stream)
        assert next(events)["type"] == "subscribed"
        assert next(events) == frame
        gap = next(events)
        assert gap["type"] == "gap" and gap["pending"] == []
        assert set(gap["last_data_received_at"]) == {channel}
        assert gap["last_data_received_at"][channel] <= gap["disconnected_at"]


def test_throttled_websocket_handshake_cannot_skip_retry_after(streams, client):
    fake = streams(lambda peer: peer.end(4008), refuse=[429], retry_after=5)
    with pytest.raises(StreamError, match="retry after 5s") as caught:
        list(client.stream("flow", give_up_after=0.3))
    assert caught.value.code == "unreachable"
    assert fake.agents == [f"nightwatch-data/{__version__}"]


def test_healthy_socket_resets_a_short_reconnect_budget(streams, client):
    def first(peer):
        peer.accept()
        peer.ping()
        time.sleep(0.35)  # Healthy for longer than this stream's retry budget.
        peer.end(1012, "restart")

    fake = streams(first, lambda peer: (peer.accept(), peer.receive(5)))
    with client.stream("flow", give_up_after=0.2) as stream:
        events = iter(stream)
        assert [next(events)["type"] for _ in range(3)] == ["subscribed", "gap", "subscribed"]
    assert fake.connections == 2


def test_shared_socket_expires_only_the_short_reader(streams, client, api):
    release = threading.Event()

    def first(peer):
        peer.accept()
        if release.wait(3):
            peer.end(1012, "rolling")

    fake = streams(
        first,
        lambda peer: (
            peer.accept(),
            peer.send({"type": "pulse", "channel": "pulse", "ticker": "SPY", "data": {"state": "fresh"}}),
            peer.receive(4),
        ),
    )
    with (
        client.stream("pulse", tickers=["SPY"], give_up_after=0) as short,
        client.feed.subscribe("pulse", tickers=["SPY"]) as long,
    ):
        reader = iter(short)
        assert next(reader)["type"] == next(long)["type"] == "subscribed"
        release.set()
        with pytest.raises(StreamError, match="unreachable"):
            next(reader)
        assert [next(long)["type"] for _ in range(3)] == ["gap", "subscribed", "pulse"]
        assert long.status().gaps == 1 and not long.status().closed
    assert fake.connections == 2 and len(api.seen) == 1


def test_paused_account_does_not_mint_another_token_during_cooldown(api, streams):
    fake = streams(lambda peer: peer.end(4003, "API access for this account is paused. Retry in 478s."), hello=False)
    with Client("fixture", base_url=api.url) as c, pytest.raises(StreamError, match="Retry in 478s") as error:
        list(c.stream("pulse", tickers=["SPY"], give_up_after=3))
    assert error.value.code == "unreachable"
    assert len(api.seen) == fake.connections == 1


def test_release_from_raw_reader_keeps_another_readers_selector(client, streams):
    ready = threading.Event()

    def script(peer):
        peer.accept()
        if ready.wait(4):
            peer.send({"type": "data", "channel": "stock-trades", "rows": [{"ticker": "QQQ"}, {"ticker": "SPY"}]})
            peer.receive(4)

    fake = streams(script)
    with client.stream("stock-trades", tickers=["SPY", "QQQ"]) as raw:
        first = iter(raw)
        assert next(first)["type"] == "subscribed"
        with client.feed.subscribe("stock-trades", tickers=["SPY"]) as other:
            assert next(other)["tickers"] == ["SPY"]
            raw.unsubscribe("stock-trades", tickers=["SPY"])
            assert next(first) == {"type": "unsubscribed", "local": True, "channel": "stock-trades", "tickers": ["SPY"]}
            ready.set()
            assert next(first)["rows"] == [{"ticker": "QQQ"}]
            assert next(other)["rows"] == [{"ticker": "SPY"}]
            assert [r["type"] for r in fake.received] == ["subscribe"]
