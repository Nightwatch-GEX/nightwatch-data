"""Public market responses that aren't fully described by OpenAPI. Only type hints, no conversion."""

from __future__ import annotations

from typing import Literal, TypedDict

from .events import FlowRow
from .response import Meta


class _Bar(TypedDict):
    bar_at: str
    open_usd: float
    high_usd: float
    low_usd: float
    close_usd: float


class StockBar(_Bar):
    volume_shares: int | None


class OptionBar(_Bar):
    date: str
    volume_contracts: int
    trade_count: int | None


class _Bars(TypedDict):
    interval: Literal["1m", "1d"]
    as_of: str | None
    total_bars: int
    returned_bars: int


class StocksBarsData(_Bars):
    ticker: str
    source_scope: str
    bars: list[StockBar]


class StocksBarsResponse(TypedDict):
    data: StocksBarsData
    _meta: Meta


class OptionsContractBarsData(_Bars):
    contract_symbol: str
    bars: list[OptionBar]


class OptionsContractBarsResponse(TypedDict):
    data: OptionsContractBarsData
    _meta: Meta


class StockPrint(TypedDict):
    traded_at: str
    price_usd: float
    size_shares: int
    condition: int | None


class StocksLastTradeData(StockPrint):
    ticker: str
    as_of: str


class StocksLastTradeResponse(TypedDict):
    data: StocksLastTradeData
    _meta: Meta


class _Window(TypedDict):
    ticker: str
    date: str
    start_time: str
    end_time: str
    as_of: str | None


class StocksPrintsData(_Window):
    total_trades: int
    returned_trades: int
    trades: list[StockPrint]


class StocksPrintsResponse(TypedDict):
    data: StocksPrintsData
    _meta: Meta


class _Quote(TypedDict):
    quoted_at: str
    bid_usd: float | None
    ask_usd: float | None


class StockQuote(_Quote):
    bid_size: int | None
    ask_size: int | None


class StocksNbboHistoryData(_Window):
    total_quotes: int
    returned_quotes: int
    quotes: list[StockQuote]


class StocksNbboHistoryResponse(TypedDict):
    data: StocksNbboHistoryData
    _meta: Meta


class StocksIndexPriceNowData(TypedDict):
    ticker: str
    as_of: str
    index_points: float


class StocksIndexPriceNowResponse(TypedDict):
    data: StocksIndexPriceNowData
    _meta: Meta


class IndexTick(TypedDict):
    observed_at: str
    index_points: float


class StocksIndexPriceTicksData(_Window):
    total_ticks: int
    returned_ticks: int
    ticks: list[IndexTick]


class StocksIndexPriceTicksResponse(TypedDict):
    data: StocksIndexPriceTicksData
    _meta: Meta


class MinuteQuote(_Quote):
    mid_usd: float | None


class OptionsQuoteData(MinuteQuote):
    contract_symbol: str


class OptionsQuoteResponse(TypedDict):
    data: OptionsQuoteData
    _meta: Meta


class UnavailableQuote(TypedDict):
    contract_symbol: str
    status: Literal["not_found", "response_too_large", "user_limited", "unavailable"]
    retry_after_seconds: float | None


class OptionsQuotesData(TypedDict):
    quotes: list[OptionsQuoteData]
    unavailable: list[UnavailableQuote]


class OptionsQuotesResponse(TypedDict):
    data: OptionsQuotesData
    _meta: Meta


class OptionsContractQuoteHistoryData(TypedDict):
    contract_symbol: str
    expiration: str
    strike_usd: float
    right: Literal["C", "P"]
    interval: Literal["1m"]
    as_of: str
    total_quotes: int
    returned_quotes: int
    quotes: list[MinuteQuote]


class OptionsContractQuoteHistoryResponse(TypedDict):
    data: OptionsContractQuoteHistoryData
    _meta: Meta


class FlowTradesResponse(TypedDict):
    data: list[FlowRow]
    _meta: Meta
