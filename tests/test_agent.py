"""Public metadata, private access checks and CLI behavior on loopback."""

import json
import os
import subprocess
import sys

import pytest

from nightwatch_data import Catalog, Client, NightwatchError, __main__, __version__

OPENAPI = "/v1/openapi.json"
DISCOVER = "/v1/discover"
AGENT = f"nightwatch-data/{__version__}"
BARS = {
    "operationId": "stocks.bars",
    "summary": "Stock bars",
    "description": "Query a single stock.",
    "parameters": [
        {"name": "ticker", "in": "path", "required": True, "schema": {"type": "string"}},
        {"name": "from", "in": "query", "required": True, "schema": {"format": "date"}},
        {"name": "limit", "in": "query", "schema": {"maximum": 20, "default": 5}, "example": 10},
        {"name": "Authorization", "in": "header", "schema": {"type": "string"}},
    ],
    "responses": {
        "200": {
            "description": "Paginated data",
            "content": {
                "application/json": {
                    "schema": {
                        "properties": {
                            "data": {
                                "type": "object",
                                "properties": {"bars": {"type": "array"}, "as_of": {"type": "string"}},
                            }
                        }
                    }
                }
            },
        }
    },
}
DOC = {
    "paths": {
        "/v1/stocks/market-ohlc-today": {"get": {"operationId": "stocks.market_ohlc_today", "summary": "Stocks OHLC"}},
        "/v1/stocks/ohlc/{ticker}": {"get": {"operationId": "stocks.ohlc"}},
        "/v1/stocks/bars/{ticker}": {"get": BARS},
        "/v1/congress/recent-trades": {"get": {"operationId": "congress.recent_trades"}},
        "/v1/futures/trades/{product}": {"get": {"operationId": "futures.trades"}},
    }
}
QUOTA = {"monthly_limit": None, "monthly_remaining": None, "monthly_reset_at": None}


@pytest.fixture
def catalog(api):
    api.script[OPENAPI] = [(200, {}, DOC)]
    return Catalog(base_url=api.url)


def account(available):
    return {
        "data": {
            "quota": {**QUOTA, "private": "quota-secret"},
            "user_id": "account-secret",
            "capabilities_detail": [
                {"command": "stocks.bars", "available": False, "tool": "other-tool"},
                {
                    "command": "futures.trades",
                    "available": available,
                    "tier": "pro_plus",
                    "tool": None,
                    "coverage": "history",
                    "extra": "other-secret",
                },
            ],
        }
    }


def test_public_id_and_path_never_fall_back_to_a_similar_operation(api, catalog, monkeypatch, tmp_path):
    (tmp_path / "netrc").write_text("machine 127.0.0.1 login local password private\n")
    monkeypatch.setenv("NETRC", str(tmp_path / "netrc"))
    monkeypatch.setenv("GEX_API_KEY", "private")
    (match,) = catalog.find("stocks.ohlc")
    assert match["path"] == "/v1/stocks/ohlc/{ticker}"
    assert catalog.find("/v1/stocks/ohlc/SPY") == [match]
    assert catalog.find("stocks.missing") == catalog.find("/v1/unknown") == []
    with pytest.raises(NightwatchError, match="find"):
        catalog.inspect("stocks.missing")
    assert catalog.find("美股分钟K线")[0]["operationId"] == "stocks.bars"
    assert [op["operationId"] for op in catalog.find("期货成交")] == ["futures.trades"]
    assert len(api.seen) == 1
    assert "Authorization" not in api.seen[0][2]
    assert api.seen[0][2]["User-Agent"] == AGENT


def test_description_and_refresh_use_live_schema_independently_of_data_queries(api, client, catalog):
    note = catalog.inspect("stocks.bars")
    assert note["required"] == ["ticker", "from"]
    assert set(note["params"]) == {"ticker", "from", "limit"}
    assert note["params"]["from"]["python_keyword"] == "from_"
    assert note["fields"] == ["bars", "as_of"]
    note["params"]["limit"]["maximum"] = 99
    text = catalog.help("/v1/stocks/bars/SPY")
    for term in ("Stock bars", "Query a single stock.", "max 20", "example 10", "default 5", "as_of", "from_"):
        assert term in text

    assert not client.find("new.feed")
    api.script[OPENAPI] = [(200, {}, {"paths": {"/v1/new": {"get": {"operationId": "new.feed"}}}})]
    assert not client.find("new.feed")
    client.refresh_catalog()
    assert client.find("new.feed")[0]["path"] == "/v1/new"
    api.script[OPENAPI] = [(503, {}, {"error": {"recoverable": False}})]
    with pytest.raises(NightwatchError):
        client.refresh_catalog()
    assert client.inspect("new.feed")["method"] == "GET"
    api.script["/v1/new"] = [(200, {}, {"data": [1]})]
    assert Client("fixture", base_url=api.url).get("/v1/new")["data"] == [1]
    assert [req[1] for req in api.seen] == [OPENAPI] * 4 + ["/v1/new"]


@pytest.mark.parametrize("available", [True, False, None])
def test_only_requested_account_access_and_monthly_quota(api, client, catalog, available):
    api.script[DISCOVER] = [(200, {}, account(available))]
    assert "account" not in client.inspect("futures.trades")
    with pytest.raises(NightwatchError):
        client.inspect("futures.miss", account=True)
    found = client.inspect("futures.trades", account=True)
    assert found["account"] == {
        "available": available,
        "quota": QUOTA,
        "tier": "pro_plus",
        "coverage": "history",
        "tool": None,
    }
    assert "secret" not in json.dumps(found)
    assert "other-tool" not in json.dumps(found)
    assert [req[1] for req in api.seen] == [OPENAPI, DISCOVER]
    assert [req[2].get("Authorization") for req in api.seen] == [None, "Bearer test-key"]
    assert client.inspect("stocks.ohlc", account=True)["account"] == {"available": None, "quota": QUOTA}
    assert client.check(compact=True) == {"sdk_version": __version__, "quota": QUOTA}
    assert client.check()["user_id"] == "account-secret"
    assert all(req[2]["User-Agent"] == AGENT for req in api.seen)


@pytest.fixture
def cli(api, catalog, capsys, monkeypatch):
    monkeypatch.delenv("GEX_API_KEY", raising=False)
    monkeypatch.delenv("NIGHTWATCH_API_KEY", raising=False)
    monkeypatch.setattr(__main__, "Catalog", lambda: catalog)
    monkeypatch.setattr(__main__, "Client", lambda: Client(base_url=api.url, max_wait=0))

    def run(*args):
        monkeypatch.setattr(sys, "argv", ["nightwatch_data", *args])
        status = __main__.main()
        out, err = capsys.readouterr()
        return status, out, err

    return run


def test_cli_lookup_without_key_and_exit_codes(cli, api):
    code, out, err = cli("guide")
    assert code == 0 and "inspect" in out and not api.seen
    code, out, err = cli("find", "期货成交", "--json")
    assert code == 0 and json.loads(out)[0]["operationId"] == "futures.trades"
    code, out, err = cli("help", "stocks.bars")
    assert code == 0 and "from_" in out
    code, out, err = cli("inspect", "stocks.bars")
    assert code == 0 and "account" not in json.loads(out)
    code, out, err = cli("find", "stocks.typo", "--json")
    assert code == 2 and json.loads(out) == []
    code, out, err = cli("inspect", "stocks.typo")
    assert code == 2 and not out and json.loads(err)["error"] == "no_exact_match"
    code, out, err = cli("check", "--compact")
    assert code == 1 and not out and "GEX_API_KEY" in json.loads(err)["hint"]
    assert [req[1] for req in api.seen] == [OPENAPI]


def test_cli_access_and_machine_readable_failures(cli, api, monkeypatch):
    monkeypatch.setenv("GEX_API_KEY", "fixture-secret")
    api.script[DISCOVER] = [(200, {}, account(True))]
    code, out, err = cli("inspect", "futures.trades", "--account")
    assert code == 0 and json.loads(out)["account"]["available"] is True and not err
    assert "secret" not in out
    code, out, err = cli("check", "--compact")
    assert code == 0 and json.loads(out) == {"sdk_version": __version__, "quota": QUOTA}
    api.script[DISCOVER] = [
        (
            429,
            {"Retry-After": "10"},
            {"error": {"code": "RATE_LIMITED", "request_id": "req-1", "recoverable": True, "private": "hidden-secret"}},
        )
    ]
    code, out, err = cli("inspect", "futures.trades", "--account")
    assert code == 1 and not out and "secret" not in err
    failure = json.loads(err)
    assert failure["status"] == 429 and failure["retry_after_seconds"] == 10
    assert failure["request_id"] == "req-1" and failure["recoverable"] is True
    assert all(req[1] in (OPENAPI, DISCOVER) for req in api.seen)


@pytest.mark.parametrize("command", [("check", "--compact"), ("inspect", "stocks.bars")])
def test_invalid_metadata_cannot_look_like_a_success_or_leak_the_response(api, cli, monkeypatch, command):
    monkeypatch.setenv("GEX_API_KEY", "fixture-secret")
    path = DISCOVER if command[0] == "check" else OPENAPI
    api.script[path] = [
        (200, {"Content-Type": "text/html"}, b"private response"),
        (200, {"Content-Type": "application/json"}, b"private response"),
    ]
    for _ in range(2):
        code, out, err = cli(*command)
        assert code == 1 and not out and json.loads(err)["error"] == "lookup_failed"
        assert "private" not in err and "secret" not in err


def test_malformed_key_is_rejected_locally_and_never_echoed(api, cli, monkeypatch):
    monkeypatch.setenv("GEX_API_KEY", "fixture-secret\ncopied instructions")
    code, out, err = cli("check", "--compact")
    assert code == 1 and not out and not api.seen
    assert "GEX_API_KEY" in json.loads(err)["hint"] and "secret" not in err


def test_cli_preview_without_credentials_and_budgeted_execution(api, cli, monkeypatch):
    window = {"ticker": "SPY", "interval": "1m", "from": "2026-12-23", "to": "2026-12-23", "limit": 20}
    args = ("stocks.bars", "--params", json.dumps(window))
    code, out, err = cli("preview", *args, "--max-units", "1")
    plan = json.loads(out)
    assert not code and not err and plan["allowed"] and (plan["units"], plan["precheck"]) == (1, 20)
    code, out, err = cli("call", *args, "--max-units", "0")
    assert code == 2 and not err and json.loads(out)["reason"] == "unit_limit"
    code, out, err = cli("call", "flow.file_download", "--max-units", "4000")
    assert code == 2 and json.loads(out)["reason"] == "not_allowed" and not api.seen
    code, out, err = cli("preview", "stocks.bars", "--params", "[]")
    assert code == 2 and not out and json.loads(err)["error"] == "invalid_input"
    monkeypatch.setenv("GEX_API_KEY", "fixture-secret")
    api.script["/v1/stocks/bars/SPY"] = [
        (200, {}, {"data": {"bars": [1, 2], "token": "secret"}, "_meta": {"request_id": "test"}})
    ]
    code, out, err = cli("call", *args, "--max-units", "1", "--max-rows", "1")
    reply = json.loads(out)
    assert not code and not err and "secret" not in out and reply["data"] == {"bars": [1]}
    assert reply["client_truncated"] and reply["usage"]["units"] == 1 and reply["usage"]["requests"] == 1
    assert len(api.seen) == 1 and reply["http"]["request_id"] == "test"


def test_cli_query_handles_long_wait_and_bad_envelopes(api, cli, monkeypatch):
    monkeypatch.setenv("GEX_API_KEY", "fixture-secret")
    args = ("call", "derived.dealer_gex_snapshot", "--params", '{"ticker":"SPY"}', "--max-units", "1")
    api.script["/v1/derived/dealer-gex/SPY/snapshot"] = [
        (503, {}, {"error": {"retry_after_seconds": 804, "code": "READ_MODEL_UNAVAILABLE", "recoverable": True}}),
        (200, {"Content-Type": "text/html"}, b"private content"),
    ]
    code, out, err = cli(*args)
    assert code == 1 and not out and json.loads(err)["retry_after_seconds"] == 804
    code, out, err = cli(*args)
    assert code == 1 and not out and "private" not in err and json.loads(err)["error"] == "lookup_failed"
    assert len(api.seen) == 2


def test_cli_and_agent_apply_the_same_prices_before_network(api, cli, monkeypatch):
    args = ("options.chain_snapshot", "--params", '{"ticker":"SPY","expiration":"2026-12-31"}')
    for command in ("preview", "call"):
        code, out, err = cli(command, *args, "--max-units", "3")
        assert code == 2 and not err and not api.seen
        assert json.loads(out)["units"] == 5 and json.loads(out)["reason"] == "unit_limit"
    trades = ("futures.trades", "--params", '{"product":"ES","session_date":"2026-12-23"}')
    code, out, err = cli("preview", *trades, "--max-units", "40")
    assert code == 0 and not err and json.loads(out)["units"] == 40
    assert not api.seen
    monkeypatch.setenv("GEX_API_KEY", "fixture")
    api.script["/v1/futures/trades/ES"] = [(200, {}, {"data": [{"product": "ES"}] * 6})]
    code, out, err = cli("call", *trades, "--max-units", "40", "--max-rows", "1")
    assert code == 0 and not err and json.loads(out)["usage"]["units"] == 2 and len(api.seen) == 1


@pytest.mark.parametrize("command", [["guide"], ["preview", "flow.trades", "--params", '{"tickers": "\u82f9\u679c"}']])
def test_piped_output_survives_a_legacy_code_page(command):
    env = {**os.environ, "PYTHONIOENCODING": "cp1252", "PYTHONUTF8": "0"}
    result = subprocess.run(
        [sys.executable, "-m", "nightwatch_data", *command], capture_output=True, env=env, timeout=20
    )
    assert b"UnicodeEncodeError" not in result.stderr and result.stdout
