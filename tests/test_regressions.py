"""Regression cases using the loopback HTTP and WebSocket servers."""

import random
import threading
import time
from urllib.parse import parse_qs, urlsplit

import pytest

from nightwatch_data import ApiError, Client, ConnectionFailed, StreamError


@pytest.mark.parametrize("method", ["pages", "all_pages"])
@pytest.mark.parametrize(
    "path,query",
    [
        ("/v1/flow/contracts/SPY260918C00600000/bucket", {"bucket_start_micros": 1789760200000000}),
        ("/v1/flow/tickers/SPY/bucket", {"window": "day", "section": "trades", "cohort": "rest"}),
    ],
)
def test_flow_bucket_reads_to_end(api, client, method, path, query):
    def page(start, end, cursor):
        data = {
            "rows": [{"aggregate_id": str(i)} for i in range(start, end)],
            "truncated": False,
            "next_cursor": cursor,
        }
        return 200, {}, {"data": data, "_meta": {"truncated": False}}

    api.script[path] = [page(0, 25, "continue"), page(25, 30, None)]
    result = list(getattr(client, method)(path, limit=25, **query))
    ids = [row["aggregate_id"] for reply in result for row in reply["data"]["rows"]]
    assert ids == [str(i) for i in range(30)]
    assert parse_qs(urlsplit(api.seen[1][1]).query)["cursor"] == ["continue"]


def test_end_of_page_is_not_a_live_resume(api, client):
    path = "/v1/derived/dealer-gex/SPY/history-1m"
    api.script[path] = [(200, {}, {"data": [], "_meta": {"next_cursor": None, "resume_cursor": "later"}})]
    assert len(list(client.pages(path, session_date="2026-09-18", max_pages=2))) == len(api.seen) == 1


def test_rejecting_second_metric_keeps_default_metric(streams, client):
    def peer_script(peer):
        a = peer.receive()
        peer.send({"type": "subscribed", "id": a["id"], "channel": "heatmap", "metric": "gex", "tickers": ["SPY"]})
        b = peer.receive()
        peer.send(
            {
                "type": "subscribe_rejected",
                "id": b["id"],
                "channel": "heatmap",
                "metric": "vex",
                "tickers": ["SPY"],
                "reason": "restricted",
            }
        )
        peer.receive(5)

    streams(peer_script)
    with client.stream("heatmap", tickers=["SPY"]) as stream:
        stream.subscribe("heatmap", metric="vex", tickers=["SPY"])
        events = iter(stream)
        assert next(events)["type"] == "subscribed"
        assert next(events)["type"] == "subscribe_rejected"


def test_temporary_refusal_visible_after_symbol_normalization(streams, client):
    def peer_script(peer):
        req = peer.receive()
        peer.send(
            {
                "type": "subscribe_rejected",
                "channel": "stock-trades",
                "tickers": ["BRK.B"],
                "id": req["id"],
                "reason": "unavailable",
            }
        )
        peer.send({"type": "subscribed", "channel": "stock-trades", "tickers": ["SPY"], "id": req["id"]})
        peer.receive(5)

    streams(peer_script)
    with client.stream("stock-trades", tickers=["BRKB", "SPY"]) as stream:
        events = iter(stream)
        first = next(events)
        assert first["type"] == "subscribe_rejected" and first["tickers"] == ["BRK.B"]


def test_token_retry_respects_long_server_wait(api):
    path = "/v1/stream/token"
    api.script[path] = [(429, {"Retry-After": "2"}, {"error": {"code": "RATE_LIMITED", "retry_after_seconds": 2}})]
    start = time.monotonic()
    with Client("fixture", base_url=api.url, max_wait=0.1) as client, pytest.raises(ApiError) as caught:
        list(client.stream("stock-trades", tickers=["SPY"], give_up_after=0.2))
    assert (caught.value.status, caught.value.retry_after) == (429, 2)
    elapsed = time.monotonic() - start
    assert len(api.seen) == 1, f"{len(api.seen)} token attempts in {elapsed:.3f}s"


def test_max_wait_also_limits_transport_retries(api, naps):
    path = "/v1/discover"
    api.script[path] = ["cut"]
    with pytest.raises(ConnectionFailed):
        Client("fixture", base_url=api.url, max_wait=0).get(path)
    assert naps == [] and len(api.seen) == 1


def test_help_identifies_required_json_body(api, client):
    path = "/v1/flow/files/{date}/download"
    schema = {"type": "object", "properties": {"version": {"type": "string"}}, "required": ["version"]}
    operation = {
        "summary": "Authorize one daily file",
        "description": "Send the exact version from the list.",
        "parameters": [{"name": "date", "in": "path", "required": True, "schema": {"type": "string"}}],
        "requestBody": {"required": True, "content": {"application/json": {"schema": schema}}},
    }
    api.script["/v1/openapi.json"] = [(200, {}, {"paths": {path: {"post": operation}}})]
    lines = client.help(path).lower().splitlines()
    assert any("version" in line and "required" in line for line in lines)


def test_last_message_cannot_outlive_max_lag_during_silence(streams, client):
    queued = threading.Event()

    def peer_script(peer):
        peer.accept()
        peer.send({"type": "data", "channel": "stock-trades", "rows": [{"ticker": "SPY"}]})
        peer.ping()
        queued.set()
        peer.receive(5)

    streams(peer_script)
    with client.stream("stock-trades", tickers=["SPY"], max_lag=0.15) as stream:
        events = iter(stream)
        assert next(events)["type"] == "subscribed"
        assert queued.wait(2)
        time.sleep(0.3)
        with pytest.raises(StreamError) as caught:
            next(events)
        assert caught.value.code == "too_slow"


@pytest.mark.parametrize("method", ["get", "pages", "all_pages"])
def test_keyword_params_merge_without_mutating_input(method, client, api):
    path = "/v1/example"
    api.script[path] = [
        (200, {}, {"data": [], "_meta": {"next_cursor": "c1"}}),
        (200, {}, {"data": [], "_meta": {"next_cursor": None}}),
    ]
    original = {"from": "a", "params": "literal", "tickers": ["SPY", "QQQ"], "limit": 10}
    list(getattr(client, method)(path, params=original, from_="b", flag=False))
    assert len(api.seen) == (1 if method == "get" else 2)
    for i, (_, url, _, _) in enumerate(api.seen):
        expected = {"from": ["b"], "tickers": ["SPY,QQQ"], "params": ["literal"], "limit": ["10"], "flag": ["false"]}
        if i:
            expected["cursor"] = ["c1"]
        assert parse_qs(urlsplit(url).query) == expected
    assert original["from"] == "a" and "cursor" not in original
    with pytest.raises(TypeError):
        list(getattr(client, method)(path, {"from": "a"}, params={"to": "b"}))


def test_literal_params_is_still_a_valid_query_name(client, api):
    api.script["/v1/example"] = [(200, {}, {"data": []})]
    client.get("/v1/example", params="literal")
    assert api.seen[0][1] == "/v1/example?params=literal"


def test_metadata_cursor_wins_even_when_explicitly_null(client, api):
    path = "/v1/example"
    data = {"rows": [], "next_cursor": "ignore", "truncated": True}
    api.script[path] = [
        (200, {}, {"data": data, "_meta": {"next_cursor": "this"}}),
        (200, {}, {"data": data, "_meta": {"next_cursor": None}}),
    ]
    pages = client.all_pages(path)
    assert len(pages) == len(api.seen) == 2 and api.seen[1][1].endswith("?cursor=this")
    assert pages[-1]["data"]["truncated"] is True


def test_bucket_page_cap_warns_without_requesting_an_extra_page(client, api):
    path = "/v1/flow/tickers/SPY/bucket"
    api.script[path] = [(200, {}, {"data": {"rows": [], "next_cursor": "left"}, "_meta": {}})]
    with pytest.warns(UserWarning, match="max_pages=1"):
        pages = client.all_pages(path, params={"section": "top_contracts"}, max_pages=1)
    assert len(pages) == len(api.seen) == 1
    assert pages[0]["data"]["next_cursor"] == "left"


def test_network_errors_and_http_waits_share_the_budget(api, naps):
    path = "/v1/discover"
    api.script[path] = [(202, {}, {"_meta": {"retry_after_seconds": 2}}), "cut", (200, {}, {})]
    with pytest.raises(ConnectionFailed):
        Client("fixture", base_url=api.url, max_wait=2.5).get(path)
    assert naps == [2] and len(api.seen) == 2
    assert api.seen[0][2]["User-Agent"] == api.seen[1][2]["User-Agent"]


@pytest.mark.parametrize("reply", ["cut", (503, {}, {}), (429, {"Retry-After": "1"}, {})])
def test_jitter_is_counted_before_sleeping(api, naps, monkeypatch, reply):
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    api.script["/v1/discover"] = [reply]
    with pytest.raises((ApiError, ConnectionFailed)):
        Client("fixture", base_url=api.url, max_wait=1.25).get("/v1/discover")
    assert not naps and len(api.seen) == 1


def test_nonrecoverable_error_on_later_page_does_not_restart_a_paid_query(api, client):
    path = "/v1/example"
    api.script[path] = [
        (200, {}, {"data": [1], "_meta": {"next_cursor": "first"}}),
        (400, {}, {"error": {"code": "VALIDATION_ERROR", "recoverable": False}}),
    ]
    with pytest.raises(ApiError) as caught:
        client.all_pages(path)
    assert caught.value.recoverable is False
    assert len(api.seen) == 2
