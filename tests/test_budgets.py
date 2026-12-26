"""Use actual counted HTTP attempts to verify pricing, page boundaries and retry decisions."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from nightwatch_data import ApiError, BudgetExceeded, Client

CONTRACT = "SPXW290615C06000000"
WINDOW = {"from_": "2026-12-23", "to": "2026-12-23"}
PRINTS = {"date": "2026-12-23", "start_time": "15:59:55.000", "end_time": "16:00:00"}


def test_known_windows_refuse_before_network(api, client):
    a = client.agent(max_units=300)
    cases = [
        ("stocks.nbbo_history", dict(PRINTS, ticker="SPY", end_time="16:00:00.001"), "5 seconds"),
        ("stocks.prints", dict(PRINTS, ticker="SPY", start_time="15:54:59"), "300 seconds"),
        ("stocks.index_price_ticks", dict(PRINTS, ticker="SPX", start_time="14:59:59"), "3600 seconds"),
        ("options.contract_prints", dict(PRINTS, contract=CONTRACT, start_time="16:00:00"), "positive"),
        ("stocks.at_time", {"ticker": "SPY", "date": PRINTS["date"], "time": "24:00:00"}, "Eastern"),
        ("flow.trades", {"limit": 26}, "25 rows"),
        ("stocks.bars", dict(WINDOW, from_="2026-11-01", interval="1m", ticker="SPY"), "31 calendar days"),
        ("options.contract_bars", dict(WINDOW, contract=CONTRACT, limit=1001), "1000 rows"),
    ]
    for name, args, hint in cases:
        plan = a.preview(name, **args)
        assert not plan.allowed and plan.reason == "invalid_parameters" and hint in plan.hint
        with pytest.raises(BudgetExceeded, match="invalid_parameters"):
            a.call(plan)
    assert a.preview(
        "options.contract_trade_greeks",
        **dict(PRINTS, contract=CONTRACT, start_time="23:00:00", end_time="24:00:00.000"),
    ).allowed
    assert not api.seen and a.usage.requests == 0


def test_variable_price_per_page_and_minimum_account_balance(api, client):
    a = client.agent(max_units=12, max_pages=6)
    cases = [
        ("options.contract_quote_history", dict(WINDOW, contract=CONTRACT, limit=6), 2, 79),
        ("options.contract_bars", dict(WINDOW, contract=CONTRACT, limit=21), 2, 2),
        ("stocks.bars", dict(WINDOW, ticker="AAPL", interval="1d", limit=10), 1, 1),
        ("stocks.nbbo_history", dict(PRINTS, ticker="AAPL", limit=11), 3, 3),
        ("stocks.index_price_ticks", dict(PRINTS, ticker="SPX", limit=21), 2, 2),
        ("options.quotes", dict(contracts=[CONTRACT, CONTRACT, CONTRACT.replace("SPXW", "SPX")]), 2, 2),
    ]
    for name, args, units, gate in cases:
        plan = a.preview(name, **args)
        assert plan.allowed and (plan.units, plan.precheck) == (units, gate)
    assert not api.seen
    api.script["/v1/options/quotes"] = [
        (200, {}, {"data": {"quotes": [{"contract_symbol": CONTRACT}], "unavailable": [{}]}})
    ]
    a.call(plan)
    assert a.usage.units == 1
    api.script["/v1/derived/dealer-gex/SPY/history"] = [(200, {}, {"data": []}), (200, {}, {"data": [{}]})]
    a.call("derived.dealer_gex_history", ticker="SPY")
    assert a.usage.units == 1
    a.call("derived.dealer_gex_history", ticker="SPY")
    assert (a.usage.units, a.usage.remaining_units) == (11, 1)
    api.script["/v1/stocks/bars/SPY"] = [(200, {}, {"data": {"bars": []}})]
    a.call("stocks.bars", ticker="SPY", interval="1m", limit=10, **WINDOW)
    assert a.usage.units == 12 and a.usage.remaining_units == 0


def test_raw_paths_cannot_escape_the_client_budget(api):
    with Client("local", base_url=api.url, max_units=1) as c:
        for path in (
            "/v1/unreviewed",
            "/v1/stocks/bars/SPY?limit=1",
            "/v1/stocks/bars/SPY",
            "/v1/stocks/quote/../SPY",
            "/v1/stocks/quote/%2FSPY",
        ):
            with pytest.raises(BudgetExceeded, match="unknown_cost"):
                c.get(path)
        with pytest.raises(BudgetExceeded, match="unit_limit"):
            c.flow.file_download(date="2026-12-23", version="v2-" + "a" * 64)
        api.script["/v1/health"] = [(200, {}, {"data": {"ok": True}})]
        c.meta.health()
        assert c.budget.usage.units == 0 and [item[1] for item in api.seen] == ["/v1/health"]


def test_discovery_can_block_changed_pricing_even_with_an_existing_plan(api, client):
    name = "stocks.bars"
    api.script["/v1/discover"] = [
        (200, {}, {"data": {"capabilities_detail": [{"command": name, "available": True, "weight": 2}]}})
    ]
    a = client.agent()
    plan = a.preview(name, ticker="SPY", interval="1m", limit=10, **WINDOW)
    assert plan.allowed
    a.check()
    with pytest.raises(BudgetExceeded, match="pricing_changed"):
        a.call(plan)
    assert a.usage.requests == 1 and len(api.seen) == 1


def test_failed_attempt_and_redirect_never_spend_or_follow_up(api):
    path = "/v1/derived/dealer-gex/SPY/snapshot"
    api.script[path] = [
        (404, {"Retry-After": "1"}, {"error": {"code": "NOT_FOUND", "recoverable": True}}),
        (302, {"Location": api.url + "/wrong"}, {}),
    ]
    with Client("fake", base_url=api.url, max_units=1) as c:
        for status in (404, 302):
            with pytest.raises(ApiError) as failure:
                c.get(path)
            assert failure.value.status == status and c.budget.usage.units == 0
        assert c.budget.usage.requests == 2 and len(api.seen) == 2


def test_sync_agents_cannot_overdraw_common_budget(api):
    path = "/v1/derived/dealer-gex/SPY/snapshot"
    api.script[path] = [(200, {}, {"data": {"ticker": "SPY"}})]
    with Client("fake", base_url=api.url, max_units=3) as c:

        def run(_):
            try:
                return c.agent().call("derived.dealer_gex_snapshot", ticker="SPY")["data"]["ticker"]
            except BudgetExceeded as failure:
                return failure.code

        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(run, range(20)))
        assert outcomes.count("SPY") == 3 and outcomes.count("unit_limit") == 17
        assert c.budget.usage.units == len(api.seen) == 3
