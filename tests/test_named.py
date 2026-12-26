"""Exercise generated methods and strict budgets over actual HTTP, with no external credential."""

import asyncio
import inspect
import json
from datetime import date
from urllib.parse import parse_qs, urlsplit

import pytest

from nightwatch_data import AsyncClient, BudgetExceeded, Client, NightwatchError, observed
from nightwatch_data.operations import bind, definitions, identify
from nightwatch_data.pricing import estimate

BARS = "/v1/stocks/bars/SPY"
WINDOW = dict(ticker="SPY", interval="1m", from_=date(2026, 12, 23), to="2026-12-23")
GEX = "/v1/derived/dealer-gex/SPY/snapshot"
OPTION = "SPXW261223C06500000"


def test_methods_and_raw_paths_share_a_client(api, client):
    api.script[BARS] = [(200, {}, {"data": {"bars": []}})]
    result = client.stocks.bars(**WINDOW)
    assert (
        result
        == client.call("stocks.bars", **WINDOW)
        == client.get(BARS, **{k: v for k, v in WINDOW.items() if k != "ticker"})
    )
    assert len(api.seen) == 3
    assert {r[1] for r in api.seen} == {BARS + "?interval=1m&from=2026-12-23&to=2026-12-23"}
    assert len(api.connections) == 1


def test_interactive_method_signatures_need_no_lookup(api, client):
    assert "stocks" in dir(client) and "bars" in dir(client.stocks)
    for method in (client.stocks.bars, AsyncClient("fake").stocks.bars):
        signature = inspect.signature(method)
        assert set(signature.parameters) >= {"ticker", "interval", "from_", "to", "limit", "cursor"}
        signature.bind(**WINDOW)
        with pytest.raises(TypeError):
            signature.bind(ticker="SPY")
    assert not api.seen


def test_validation_never_falls_back_or_sends_an_ambiguous_request(api, client):
    with pytest.raises(NightwatchError):
        client.call("stocks.bar", **WINDOW)
    for change in [
        dict(ticker="../Q"),
        dict(ticker="A?b"),
        {"from": "2025-01-01"},
        dict(interval="3m"),
        dict(limit=-1),
        dict(ticker=None),
        dict(unknown=True),
        dict(to="2026-02-30"),
    ]:
        with pytest.raises(ValueError):
            client.call("stocks.bars", **{**WINDOW, **change})
    with pytest.raises(ValueError):
        client.institutions.holdings(name="%2F..")
    assert not api.seen


def test_bound_requests_and_exact_contract_roots(api, client):
    api.script["/v1/options/quotes"] = api.script["/v1/flow/trades"] = [(200, {}, {"data": {}})]
    client.options.quotes(contracts=["O:" + OPTION, OPTION.replace("W", ""), OPTION])
    client.flow.trades(contract_symbols=[OPTION])
    assert parse_qs(urlsplit(api.seen[0][1]).query) == {"contracts": [OPTION + "," + OPTION.replace("W", "")]}
    assert parse_qs(urlsplit(api.seen[1][1]).query) == {"contract_symbols": ["O:" + OPTION]}
    with pytest.raises(ValueError):
        client.options.quote(contract="SPXW261332C00100000")
    assert len(api.seen) == 2


def test_post_body_and_anonymous_metadata(api, client):
    p = "/v1/flow/files/2026-12-23/download"
    api.script[p] = api.script["/v1/health"] = [(200, {}, {"data": {}})]
    client.flow.file_download(date="2026-12-23", version="v2-" + "a" * 64)
    client.meta.health()
    assert api.seen[0][:2] == ("POST", p)
    assert json.loads(api.seen[0][3]) == {"version": "v2-" + "a" * 64}
    assert "Authorization" not in api.seen[1][2]


def test_reviewed_operation_matrix():
    for name, item in definitions().items():
        values = {}
        for p in item["parameters"]:
            if not p.get("required"):
                continue
            schema = p["schema"]
            key = p["name"]
            value = schema.get("enum", ["SPY"])[0]
            if schema.get("format") == "date" or "oneOf" in schema:
                value = "2026-12-23"
            elif "contract" in key:
                value = OPTION
            elif schema.get("type") == "integer":
                value = 1
            elif key == "version":
                value = "v3-" + "a" * 64
            elif key in ("time", "start_time", "end_time"):
                value = "09:30:05" if key == "end_time" else "09:30:00"
            values[key] = value
        bound = bind(name, values)
        assert identify(bound.method, bound.path) == name
        assert estimate(name, dict(bound.query)) is not None
        assert set(dict(bound.query)) == {
            p["name"] for p in item["parameters"] if p["in"] == "query" and p.get("required")
        }
    assert estimate("unreviewed.operation", {}) is None


def test_both_cache_validations_keep_the_original_body_and_distinct_observations(api, client):
    body = {"data": {"ticker": "SPY"}, "_meta": {"request_id": "old", "data_freshness_seconds": 6}}
    responses = [(200, {"ETag": '"v1"'}, body), (304, {"X-Request-Id": "new", "X-RateLimit-Remaining": "3"}, b"")]
    api.script[GEX] = responses * 2

    def check(first, second):
        assert first == second == body
        assert observed(first).request_id == "old" and observed(second).request_id == "new"
        assert observed(second).status == 304 and observed(second).rate_remaining == 3
        assert observed(second).age_seconds >= 6

    check(client.get(GEX), client.get(GEX))
    assert client.budget.usage.units == 1

    async def run():
        async with AsyncClient("fake", base_url=api.url) as ac:
            check(await ac.get(GEX), await ac.derived.dealer_gex_snapshot(ticker="SPY"))
            assert ac.budget.usage.units == 1

    asyncio.run(run())


def test_account_precheck_and_pages_have_different_costs(api):
    api.script[BARS] = [
        (200, {}, {"data": {"bars": [1] * 21}, "_meta": {"next_cursor": "p2"}}),
        (200, {}, {"data": {"bars": [2]}}),
    ]
    with Client("test", base_url=api.url, max_units=3) as c:
        a = c.agent(max_units=3, max_pages=2, max_rows=40)
        plan = a.preview("stocks.bars", limit=40, **WINDOW)
        assert (plan.units, plan.precheck) == (2, 20)
        reply = a.call(plan)
        assert reply["_meta"]["next_cursor"] == "p2" and a.usage.remaining_units == 1
        with pytest.raises(BudgetExceeded, match="unit_limit"):
            a.call(plan)
        a.call("stocks.bars", limit=20, **WINDOW)
        assert a.usage.units == c.budget.usage.units == 3
        with pytest.raises(BudgetExceeded):
            c.get(GEX)
    assert len(api.seen) == 2


def test_search_plans_and_forbidden_operations_are_offline(api, client):
    a = client.agent()
    for words, expected in [
        ("期权最大痛点", "options.max_pain"),
        ("期权大单", "flow.trades"),
        ("异动期权", "flow.trades"),
        ("波动率异动", "volatility.anomaly"),
        ("卖空比例", "shorts.volume_and_ratio"),
        ("期货逐笔", "futures.trades"),
        ("SPY 美股分钟K线", "stocks.bars"),
        ("实时 VEX 热力图", "derived.dealer_heatmap_live"),
        ("ES futures sessions", "futures.sessions"),
        ("AAPL stock last trade", "stocks.last_trade"),
        ("SPXW 期权链快照", "options.chain_snapshot"),
        ("SPY 的 Dealer GEX 快照", "derived.dealer_gex_snapshot"),
    ]:
        assert a.find(words)[0]["operationId"] == expected
    assert not a.find("stocks.quotes_typo")
    assert "from" in a.preview("stocks.bars", ticker="SPY").missing
    for name in ["flow.file_download", "stream.token", "meta.discover", "/v1/anything", "flow.files"]:
        assert not a.preview(name).allowed
        with pytest.raises(BudgetExceeded):
            a.call(name)
    plan = a.preview("stocks.quote", ticker="SPY")
    with pytest.raises(ValueError):
        client.agent().call(plan)
    with pytest.raises(ValueError):
        a.call(plan, ticker="OTHER")
    assert not api.seen


def test_discovery_limits_and_compaction(api, client):
    api.script["/v1/discover"] = [
        (
            200,
            {},
            {
                "data": {
                    "user": {"email": "private"},
                    "quota": {"monthly_remaining": 12},
                    "capabilities_detail": [{"command": "stocks.quote", "available": False}],
                }
            },
        )
    ]
    api.script[GEX] = [(200, {}, {"data": {"strikes": [1, 2], "source_at": "source"}, "_meta": {"request_id": "id"}})]
    a = client.agent(max_rows=1)
    assert a.check() == {"monthly_remaining": 12}
    assert a.preview("stocks.quote", ticker="SPY").reason == "unavailable"
    assert a.preview("stocks.bars", limit=1, **WINDOW).reason == "account_precheck"
    reply = a.call("derived.dealer_gex_snapshot", ticker="SPY")
    assert reply["client_truncated"] and reply["data"] == {"strikes": [1], "source_at": "source"}
    assert reply["http"]["request_id"] == "id"
    assert a.usage.requests == 2


@pytest.mark.parametrize("version", ["v3-" + "a" * 64, "b" * 64, "2030:next-format"])
def test_identifier_formats_are_left_to_the_server(version):
    bound = bind("flow.file_download", {"date": "2026-12-23", "version": version})
    assert dict(bound.body) == {"version": version}
