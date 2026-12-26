"""Public types for the streaming API. Keep the wire dictionaries and their original units."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Literal, TypedDict, Union

from .models import (
    DerivedDealerGexSnapshotData,
    DerivedDealerHeatmapLiveData,
    FuturesDefinitionHistoryDataItem,
    FuturesStatisticsDataItem,
    FuturesStatusHistoryDataItem,
    FuturesTradesDataItem,
)

FuturesChannel = Literal["futures-trades", "futures-definitions", "futures-statistics", "futures-status"]
Channel = Literal[FuturesChannel, "stock-trades", "index-price", "option-quotes", "heatmap", "pulse", "flow"]
Delivery = Literal["events", "latest"]
Metric = Literal["gex", "vex"]


class _LocalOptions(TypedDict, total=False):
    tickers: Iterable[str]
    contracts: Iterable[str]
    products: Iterable[str]
    metric: Metric
    filter: dict[str, Any]
    delivery: Delivery
    queue_size: int
    max_bytes: int
    max_lag: float


class LocalScope(_LocalOptions):
    channel: Channel


class StockTrade(TypedDict):
    ticker: str
    reported_at: str
    price_usd: float
    size: int
    condition: int | None


class IndexPrice(TypedDict):
    ticker: str
    as_of: str
    index_points: float


class OptionQuote(TypedDict):
    contract_symbol: str
    quoted_at: str
    bid_usd: float | None
    ask_usd: float | None
    mid_usd: float | None
    bid_size: int | None
    ask_size: int | None


class FlowRow(TypedDict):
    aggregate_id: str | None
    print_count: int | None
    kind: Literal["order", "package"] | None
    session_date: str | None
    bucket_start_at: str | None
    bucket_end_at: str | None
    occurred_at: str | None
    ticker: str | None
    contract_symbol: str | None
    expiration: str | None
    right: str | None
    side: str | None
    strategy: str | None
    asset_class: str | None
    premium_usd: float | None
    net_premium_usd: float | None
    contracts: int | None
    avg_fill_usd: float | None
    last_fill_usd: float | None
    open_interest: int | None
    session_volume: int | None
    nbbo_bid_usd: float | None
    nbbo_ask_usd: float | None
    underlying_price_usd: float | None
    min_strike_usd: float | None
    max_strike_usd: float | None
    min_dte: int | None
    max_dte: int | None
    min_iv_pct: float | None
    max_iv_pct: float | None
    min_moneyness_pct: float | None
    max_moneyness_pct: float | None
    has_sweep: bool | None
    volume_greater_than_oi: bool | None
    size_greater_than_oi: bool | None
    contains_stock_leg: bool | None
    debit_credit: str | None
    leg_count: int | None


class _ControlFields(TypedDict, total=False):
    tickers: list[str]
    contracts: list[str]
    products: list[str]
    product: str
    contract_symbol: str
    mode: Literal["live", "snapshot"]
    metric: Metric
    id: str | None
    code: str | int
    reason: str
    disconnected_at: str


class Control(_ControlFields):
    type: Literal["subscribed", "subscribe_rejected", "unsubscribed", "gap", "resync", "error"]
    channel: Channel


class StockBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["stock-trades"]
    rows: list[StockTrade]


class IndexBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["index-price"]
    rows: list[IndexPrice]


class OptionBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["option-quotes"]
    rows: list[OptionQuote]
    mode: Literal["live", "snapshot"]


class FuturesTradesBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["futures-trades"]
    rows: list[FuturesTradesDataItem]


class FuturesDefinitionHistoryBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["futures-definitions"]
    rows: list[FuturesDefinitionHistoryDataItem]


class FuturesStatisticsBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["futures-statistics"]
    rows: list[FuturesStatisticsDataItem]


class FuturesStatusHistoryBatch(TypedDict):
    type: Literal["data"]
    channel: Literal["futures-status"]
    rows: list[FuturesStatusHistoryDataItem]


class FlowBatch(TypedDict):
    type: Literal["flow"]
    channel: Literal["flow"]
    rows: list[FlowRow]


class Pulse(TypedDict):
    type: Literal["pulse"]
    channel: Literal["pulse"]
    ticker: str
    seq: int
    data: DerivedDealerGexSnapshotData


class Heatmap(TypedDict):
    type: Literal["heatmap"]
    channel: Literal["heatmap"]
    ticker: str
    metric: Metric
    seq: int
    data: DerivedDealerHeatmapLiveData


# The two literal keys let type checkers narrow events before the caller reads a payload.
Event = Union[
    Control,
    StockBatch,
    IndexBatch,
    OptionBatch,
    FlowBatch,
    Pulse,
    Heatmap,
    FuturesTradesBatch,
    FuturesDefinitionHistoryBatch,
    FuturesStatisticsBatch,
    FuturesStatusHistoryBatch,
]


@dataclass(frozen=True)
class Latest:
    """One local observation. No read starts a network operation."""

    usable: bool
    reason: str | None
    data: dict[str, Any] | None = None
    source_at: str | None = None
    age_seconds: float | None = None
    received_at: str | None = None
    mode: str | None = None
    gaps: int = 0
    complete: bool = False


@dataclass(frozen=True)
class ReaderStatus:
    queued: int
    queued_bytes: int
    oldest_seconds: float
    coalesced: int
    gaps: int
    closed: bool
    reason: str | int | None
