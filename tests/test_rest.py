import json
import math
import threading
import time
from datetime import date
from email.utils import formatdate

import pytest

import nightwatch_data
from nightwatch_data import ApiError, Client, ConnectionFailed, NightwatchError

OK = (200, {}, {"data": [1], "_meta": {"next_cursor": None}})


def failure(status, code, headers=None, **extra):
    error = {"code": code, "message": "m", "hint": "h", "docs_url": "d", "request_id": "r1", **extra}
    return (status, headers or {}, {"error": error})


def test_sends_key_version_and_parameters(api, client):
    api.script["/v1/x"] = [OK]
    assert client.get("/v1/x", {"a": None}, from_=date(2026, 1, 2), tickers=["A", "B"], flag=True, new_one=5)[
        "data"
    ] == [1]
    method, path, headers, _ = api.seen[0]
    assert (method, path) == ("GET", "/v1/x?from=2026-01-02&tickers=A%2CB&flag=true&new_one=5")
    assert headers["Authorization"] == "Bearer test-key"
    assert headers["User-Agent"] == f"nightwatch-data/{nightwatch_data.__version__}"
    assert "gzip" in headers["Accept-Encoding"]


def test_netrc_does_not_replace_the_key(api, client, tmp_path, monkeypatch):
    (tmp_path / "netrc").write_text("machine 127.0.0.1 login a password b\n")
    monkeypatch.setenv("NETRC", str(tmp_path / "netrc"))
    api.script["/v1/x"] = [OK]
    client.get("/v1/x")
    assert api.seen[0][2]["Authorization"] == "Bearer test-key"


def test_key_is_required_and_never_shown(monkeypatch):
    monkeypatch.delenv("GEX_API_KEY", raising=False)
    monkeypatch.delenv("NIGHTWATCH_API_KEY", raising=False)
    with pytest.raises(NightwatchError, match="GEX_API_KEY"):
        Client()
    monkeypatch.setenv("NIGHTWATCH_API_KEY", " secret\n")
    assert "secret" not in repr(Client()) + str(vars(Client())["_transport"])


def test_reuses_one_connection(api, client):
    api.script["/v1/x"] = [OK]
    for _ in range(5):
        client.get("/v1/x")
    assert len(api.connections) == 1


def test_waits_as_long_as_the_server_asks(api, client, naps):
    api.script["/v1/x"] = [failure(429, "RATE_LIMITED", recoverable=True, retry_after_seconds=7), OK]
    assert client.get("/v1/x")["data"] == [1]
    assert naps == [7]


def test_waits_for_data_being_prepared(api, client, naps):
    pending = (202, {}, {"data": None, "_meta": {"retry_after_seconds": 3}})
    api.script["/v1/x"] = [pending, pending, OK]
    assert client.get("/v1/x")["data"] == [1]
    assert naps == [3, 3]


@pytest.mark.parametrize(
    "answer",
    [
        failure(429, "QUOTA_EXHAUSTED", recoverable=True, retry_after_seconds=900_000),
        failure(503, "NEW_CODE", recoverable=False, retry_after_seconds=1),
        failure(400, "VALIDATION_ERROR"),
        failure(500, "INTERNAL"),
    ],
)
def test_raises_at_once_when_waiting_does_not_help(api, client, naps, answer):
    api.script["/v1/x"] = [answer]
    with pytest.raises(ApiError) as caught:
        client.get("/v1/x")
    assert naps == [] and len(api.seen) == 1
    assert (caught.value.status, caught.value.hint, caught.value.request_id) == (answer[0], "h", "r1")
    assert caught.value.code in str(caught.value)


def test_stops_waiting_after_max_wait(api, naps):
    api.script["/v1/x"] = [failure(429, "IN_FLIGHT_EXCEEDED", retry_after_seconds=20)]
    with pytest.raises(ApiError, match="IN_FLIGHT_EXCEEDED"):
        Client("k", base_url=api.url, max_wait=50).get("/v1/x")
    assert naps == [20, 20]


def test_gives_up_on_a_lasting_server_error_that_names_a_delay(api, client, naps):
    api.script["/v1/x"] = [failure(503, "READ_MODEL_UNAVAILABLE", recoverable=True, retry_after_seconds=3)]
    with pytest.raises(ApiError, match="READ_MODEL_UNAVAILABLE") as caught:
        client.get("/v1/x")
    assert naps == [3, 3, 3] and len(api.seen) == 4
    assert "Check market hours" in caught.value.hint and caught.value.hint.endswith("h")


def test_suggests_market_hours_only_after_repeated_server_errors(api, naps):
    for delay, expected in ((40, [40, 40]), (5400, [])):
        naps.clear()
        api.script["/v1/x"] = [failure(503, "READ_MODEL_UNAVAILABLE", recoverable=True, retry_after_seconds=delay)]
        with pytest.raises(ApiError) as caught:
            Client("k", base_url=api.url).get("/v1/x")
        assert naps == expected and ("Check market hours" in caught.value.hint) == bool(expected)


def test_repeats_get_after_dropped_connection_and_html_error(api, client, naps):
    api.script["/v1/x"] = ["cut", (502, {"Content-Type": "text/html"}, b"<html>bad gateway"), OK]
    assert client.get("/v1/x")["data"] == [1]
    assert naps == [1, 2]


def test_gives_up_on_a_dead_connection(api, client, naps):
    api.script["/v1/x"] = ["cut"]
    with pytest.raises(ConnectionFailed):
        client.get("/v1/x")
    assert len(api.seen) == 4


@pytest.mark.parametrize("answer", ["cut", (503, {}, b""), failure(429, "RATE_LIMITED", retry_after_seconds=1)])
def test_never_repeats_other_methods(api, client, naps, answer):
    api.script["/v1/x"] = [answer, OK]
    with pytest.raises(NightwatchError):
        client.request("POST", "/v1/x", json={"a": 1})
    assert len(api.seen) == 1 and json.loads(api.seen[0][3] or b"{}") == {"a": 1}


class Bucket:
    """The server's limiter: 60 requests, refilled by one per second. Its clock is far from ours."""

    def __init__(self):
        self.tokens, self.at, self.refused = 60.0, time.monotonic(), 0
        self.lock = threading.Lock()

    def __call__(self):
        with self.lock:
            now = time.monotonic()
            self.tokens, self.at = min(60.0, self.tokens + now - self.at), now
            allowed = self.tokens >= 1
            self.tokens -= allowed
            self.refused += not allowed
            headers = {
                "Date": formatdate(2051222400 + int(now), usegmt=True),
                "X-RateLimit-Limit": "60",
                "X-RateLimit-Remaining": str(int(self.tokens)),
                "X-RateLimit-Reset": str(2051222400 + math.ceil(now + 60 - self.tokens)),
            }
        return (200, headers, {"data": 1}) if allowed else failure(429, "RATE_LIMITED", headers, retry_after_seconds=1)


def test_keeps_going_at_the_refill_rate_when_the_allowance_is_used_up(api, client, naps):
    bucket = Bucket()
    api.script["/v1/x"] = [bucket]
    for _ in range(90):
        client.get("/v1/x")
    assert 28 <= sum(naps) <= 36, "60 at once, then about one per second"
    assert max(naps) < 2.1 and bucket.refused <= 2


@pytest.mark.parametrize("reset", ["2051222395", "2051240000", "soon", None])
def test_an_implausible_window_never_blocks(api, client, naps, reset):
    headers = {"Date": "Mon, 01 Jan 2035 00:00:00 GMT", "X-RateLimit-Remaining": "0", "X-RateLimit-Limit": "60"}
    if reset:
        headers["X-RateLimit-Reset"] = reset
    api.script["/v1/x"] = [(200, headers, {"data": 1})]
    client.get("/v1/x")
    client.get("/v1/x")
    assert naps == []


def test_unchanged_data_is_not_sent_again(api, client):
    api.script["/v1/x"] = [(200, {"ETag": '"a"'}, {"data": [1]})]
    first = client.get("/v1/x")
    first["data"].append("changed by the caller")
    assert client.get("/v1/x")["data"] == [1]
    assert api.seen[1][2]["If-None-Match"] == '"a"'
    client.get("/v1/x", other=1)
    assert "If-None-Match" not in api.seen[2][2]


def test_remembered_responses_stay_within_a_budget(api, client, monkeypatch):
    monkeypatch.setattr("nightwatch_data.transport.REMEMBERED_BYTES", 5000)
    api.script["/v1/x"] = [(200, {"ETag": '"a"'}, {"data": "x" * 1000})]
    for number in range(20):
        client.get("/v1/x", n=number)
    remembered = client._transport._remembered
    assert remembered._size == sum(len(r.content) for _, r in remembered._items.values()) <= 5000
    client.get("/v1/x", n=19)
    client.get("/v1/x", n=0)
    assert ["If-None-Match" in request[2] for request in api.seen[-2:]] == [True, False]


def test_returns_other_content_as_bytes(api, client):
    api.script["/v1/x"] = [(200, {"Content-Type": "text/csv"}, b"a,b\n")]
    assert client.get("/v1/x") == b"a,b\n"


def test_shows_a_notice_once(api, client, caplog):
    api.script["/v1/x"] = [(200, {"X-Nightwatch-Notice": "Please upgrade"}, {"data": 1})]
    client.get("/v1/x")
    client.get("/v1/x")
    assert caplog.text.count("Please upgrade") == 1


def page(rows, cursor):
    return (200, {}, {"data": rows, "_meta": {"next_cursor": cursor}})


def test_pages_follow_the_cursor_and_warn_when_cut_short(api, client):
    api.script["/v1/x"] = [page([1], "c1"), page([2], None)]
    assert [p["data"] for p in client.pages("/v1/x", limit=1)] == [[1], [2]]
    assert api.seen[1][1] == "/v1/x?limit=1&cursor=c1"
    api.script["/v1/x"] = [page([1], "c1")]
    with pytest.warns(UserWarning, match="max_pages=2"):
        assert len(list(client.pages("/v1/x", max_pages=2))) == 2


def test_all_pages_starts_over_when_the_cursor_expires(api, client):
    api.script["/v1/x"] = [page([1], "old"), failure(400, "VALIDATION_ERROR"), page([3], "new"), page([4], None)]
    assert [p["data"] for p in client.all_pages("/v1/x")] == [[3], [4]]


def test_all_pages_does_not_repeat_a_wrong_request(api, client):
    api.script["/v1/x"] = [failure(400, "VALIDATION_ERROR")]
    with pytest.raises(ApiError):
        client.all_pages("/v1/x")
    assert len(api.seen) == 1


def test_rejects_unfinished_paths(client):
    with pytest.raises(ValueError, match="placeholder"):
        client.get("/v1/quote/{ticker}")
    with pytest.raises(ValueError, match="/v1/"):
        client.get("https://example.com/v1/x")


DOCUMENT = {
    "paths": {
        "/v1/options/iv-rank/{ticker}": {
            "get": {
                "operationId": "options.iv_rank",
                "summary": "Implied volatility rank",
                "parameters": [
                    {
                        "name": "ticker",
                        "in": "path",
                        "required": True,
                        "schema": {"type": "string"},
                        "description": "Symbol",
                    },
                    {"name": "limit", "in": "query", "schema": {"type": "integer", "maximum": 25}},
                    {"name": "If-None-Match", "in": "header", "schema": {"type": "string"}},
                ],
            }
        },
        "/v1/stocks/quote/{ticker}": {"get": {"operationId": "stocks.quote", "summary": "Stock quote"}},
    }
}


def test_find_and_help_read_the_live_description(api, client):
    api.script["/v1/openapi.json"] = [(200, {}, DOCUMENT)]
    assert [item["path"] for item in client.find("volatility rank")] == ["/v1/options/iv-rank/{ticker}"]
    text = client.help("/v1/options/iv-rank/SPY")
    assert "ticker (string, required) Symbol" in text and "limit (integer, max 25, optional)" in text
    assert "If-None-Match" not in text
    assert len(api.seen) == 1
    with pytest.raises(NightwatchError, match="find"):
        client.help("/v1/unknown")


def test_threads_do_not_share_connections(api, client):
    from concurrent.futures import ThreadPoolExecutor

    api.script["/v1/x"] = [OK]
    with ThreadPoolExecutor(3) as pool:
        assert all(r["data"] == [1] for r in pool.map(lambda _: time.sleep(0.01) or client.get("/v1/x"), range(12)))
    assert len(api.connections) <= 3
