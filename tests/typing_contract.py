"""Run mypy --strict --warn-unused-ignores on this file against the installed wheel.

An unused ignore means a deliberately invalid call below stopped raising a type error.
"""

from __future__ import annotations

from nightwatch_data import AsyncClient, Client, Event, LocalScope
from nightwatch_data.models import DerivedDealerGexSnapshotResponse


def sync_queries(api: Client) -> tuple[float | None, int | None]:
    snapshot: DerivedDealerGexSnapshotResponse = api.call("derived.dealer_gex_snapshot", ticker="SPY")
    spot: float | None = snapshot["data"]["spot_usd"]
    bar = api.stocks.bars(ticker="SPY", interval="1m", from_="2026-12-23", to="2026-12-23")["data"]["bars"][0]
    stock_volume: int | None = bar["volume_shares"]
    api.derived.dealer_gex_snapshot()  # type: ignore[call-arg]
    api.stocks.bars(ticker="SPY", interval="3m", from_="2026-12-23", to="2026-12-23")  # type: ignore[arg-type]
    snapshot["data"]["spot_in_cents"]  # type: ignore[typeddict-item]
    bar["volume_contracts"]  # type: ignore[typeddict-item]
    return spot, stock_volume


def handle(event: Event) -> float | str | None:
    if event["type"] == "data":
        if event["channel"] == "stock-trades":
            event["rows"][0]["ask_usd"]  # type: ignore[typeddict-item]
            return event["rows"][0]["price_usd"]
        if event["channel"] == "futures-trades":
            event["rows"][0]["price_usd"]  # type: ignore[typeddict-item]
            return event["rows"][0]["price"]
        if event["channel"] == "option-quotes":
            return event["rows"][0]["ask_usd"]
    if event["type"] == "heatmap":
        return event["data"]["net_usd"][0][0]
    if event["type"] == "flow":
        return event["rows"][0]["aggregate_id"]
    return None


async def async_queries(api: AsyncClient) -> None:
    result: DerivedDealerGexSnapshotResponse = await api.derived.dealer_gex_snapshot(ticker="SPY")
    await api.derived.dealer_gex_snapshot(symbol="SPY")  # type: ignore[call-arg]
    scopes: list[LocalScope] = [{"channel": "pulse", "tickers": [result["data"]["ticker"]]}]
    scopes.append({"channel": "futures-trades", "products": ["ES"]})
    async with api.feed.serve_local(scopes), api.feed.subscribe("stock-trades", tickers=["SPY"]) as reader:
        async for event in reader:
            handle(event)
