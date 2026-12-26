"""Regression cases from public price changes. The application never reads this fixture."""

import asyncio

import pytest

from nightwatch_data import AsyncClient, BudgetExceeded, Client
from nightwatch_data.pricing import estimate

CHAIN = "options.chain_snapshot"
PATH = "/v1/options/chain-snapshot/SPY"
TERMS = {"ticker": "SPY", "expiration": "2026-12-31"}
TRADES = {"product": "ES", "session_date": "2026-12-23"}


def discovery(name, weight):
    return 200, {}, {"data": {"capabilities_detail": [{"command": name, "available": True, "weight": weight}]}}


def test_price_changes_before_first_discovery():
    groups = {
        5: (
            "derived.dealer_gex_live",
            "options.chain_greeks",
            "options.chain_greeks_history",
            "options.chain_last_trade",
            "options.chain_market_value",
            "options.chain_ohlc",
            CHAIN,
        ),
        10: ("options.contract_greeks_series", "options.contract_intraday", "stocks.market_ohlc_today", "stocks.ohlc"),
        15: ("options.chain_history", "derived.dealer_heatmap_live"),
    }
    for expected, names in groups.items():
        for name in names:
            price = estimate(name, {})
            assert (price.units, price.precheck, price.charged({"data": []})) == (expected,) * 3, name


def test_small_budget_blocks_every_entry_before_and_after_check(api):
    api.script["/v1/discover"] = [discovery(CHAIN, 5)]
    with Client("fixture", base_url=api.url, max_units=3) as c:
        agent = c.agent()
        for _ in range(2):
            plan = agent.preview(CHAIN, **TERMS)
            assert not plan.allowed and (plan.units, plan.reason) == (5, "unit_limit")
            for send in (
                lambda: c.get(PATH, expiration=TERMS["expiration"]),
                lambda: c.options.chain_snapshot(**TERMS),
                lambda: c.call(CHAIN, **TERMS),
                lambda: agent.call(CHAIN, **TERMS),
            ):
                with pytest.raises(BudgetExceeded, match="unit_limit"):
                    send()
            if not api.seen:
                c.check()
        assert [req[1] for req in api.seen] == ["/v1/discover"]
        assert c.budget.usage.units == 0


def test_fixed_price_increase_rechecks_existing_plans_across_agent_and_client(api):
    api.script["/v1/discover"] = [discovery(CHAIN, 5), discovery(CHAIN, 9), discovery(CHAIN, 1)]
    api.script[PATH] = [(200, {}, {"data": []})]
    with Client("fixture", base_url=api.url, max_units=10) as c:
        agent = c.agent(max_units=5)
        c.check(compact=True)
        plan = agent.preview(CHAIN, **TERMS)
        assert plan.allowed and plan.units == 5
        agent.check()
        with pytest.raises(BudgetExceeded, match="unit_limit"):
            agent.call(plan)
        assert agent.preview(CHAIN, **TERMS).units == 9
        c.options.chain_snapshot(**TERMS)
        assert c.budget.usage.units == 9
        c.check()
        assert agent.preview(CHAIN, **TERMS).units == 5
        with pytest.raises(BudgetExceeded, match="unit_limit"):
            c.get(PATH, expiration=TERMS["expiration"])
        assert sum(r[1].startswith(PATH) for r in api.seen) == 1


@pytest.mark.parametrize(("count", "units"), [(0, 0), (1, 1), (5, 1), (6, 2), (16, 4), (200, 40)])
def test_futures_reserve_page_then_settle_rows_before_agent_truncation(api, client, count, units):
    name = "futures.trades"
    api.script["/v1/futures/trades/ES"] = [(200, {}, {"data": [{"product": "ES"}] * count})]
    small = client.agent(max_units=3)
    assert small.preview(name, **TRADES).reason == "unit_limit"
    assert small.preview(name, **TRADES, limit=15).allowed
    assert not small.preview(name, **TRADES, limit=16).allowed
    assert small.preview(name, **TRADES, limit=201).reason == "invalid_parameters"
    assert not api.seen
    a = client.agent(max_units=40, max_rows=1)
    plan = a.preview(name, **TRADES)
    assert plan.allowed and (plan.units, plan.precheck) == (40, 40)
    result = a.call(plan)
    assert len(result["data"]) == min(count, 1)
    assert a.usage.units == client.budget.usage.units == units
    assert a.usage.pending == 0 and len(api.seen) == 1


def test_async_discovery_drift_refuses_dynamic_rate_and_charges_fixed_rate(api):
    api.script["/v1/discover"] = [discovery("futures.trades", 2), discovery(CHAIN, 7)]
    api.script[PATH] = [(200, {}, {"data": []})]

    async def run():
        async with AsyncClient("fixture", base_url=api.url, max_units=100) as c:
            agent = c.agent(max_units=100)
            await c.check()
            with pytest.raises(BudgetExceeded, match="pricing_changed"):
                await c.futures.trades(**TRADES)
            await agent.check()
            await c.options.chain_snapshot(**TERMS)
            assert c.budget.usage.units == 7
            assert len(api.seen) == 3

    asyncio.run(run())


def test_partial_or_unrecognized_envelope_does_not_refund_the_reservation():
    price = estimate("futures.trades", {"limit": "16"})
    for bad in (None, {}, {"data": {"rows": []}}, {"data": None}):
        assert price.charged(bad) == 4
    grant = estimate("flow.file_download", {})
    assert grant.charged({"data": {"charged_units": 0}}) == 0
    assert grant.charged({"data": {"charged_units": True}}) == grant.units
    assert grant.charged({"data": {"charged_units": -1}}) == grant.units
