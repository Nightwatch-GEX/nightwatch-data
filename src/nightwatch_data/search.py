"""Bilingual market vocabulary for catalog discovery. Never select an operation to execute."""

from __future__ import annotations

import re

_WORDS = {
    "期权订单流": "flow",
    "订单流": "flow",
    "做市商": "dealer",
    "热力图": "heatmap",
    "隐含波动率": "iv",
    "已实现波动率": "realized volatility",
    "波动率": "volatility",
    "交易日": "sessions",
    "交易时段": "sessions",
    "期限结构": "term structure",
    "风险利率": "risk free rates",
    "风险逆转": "risk reversal",
    "最大痛点": "max pain",
    "期权大单": "flow trades",
    "异动期权": "flow trades",
    "期权异动": "flow trades",
    "波动率异动": "volatility anomaly",
    "期权链": "options chain",
    "期权": "options",
    "合约": "contract",
    "行权价": "strike",
    "未平仓量": "oi",
    "持仓量": "oi",
    "到期日": "expiration",
    "到期": "expiry",
    "当日到期": "0dte",
    "期货逐笔": "futures trades",
    "股指期货": "futures",
    "期货": "futures",
    "指数": "index",
    "美股": "stocks",
    "股票": "stocks",
    "分钟线": "1m bars",
    "分钟": "1m",
    "k线": "bars",
    "日线": "daily",
    "盘中": "intraday",
    "开高低收": "ohlc",
    "分时": "intraday",
    "历史": "history",
    "逐笔": "prints ticks",
    "最近一笔": "last",
    "成交量": "volume",
    "成交": "trades",
    "报价": "quote",
    "买卖报价": "nbbo quote",
    "点位": "price",
    "价格": "price",
    "买卖价": "quote",
    "标准": "standard",
    "暗池": "darkpool",
    "公司": "company",
    "概况": "profile",
    "基本面": "fundamentals",
    "分红": "dividends",
    "股息": "dividends",
    "拆股": "splits",
    "上市股票": "stocks listings",
    "上市公司": "stocks listings",
    "公司财报": "earnings",
    "财报": "earnings",
    "机构": "institutions",
    "持仓": "holdings",
    "现金流量表": "cash flows",
    "资产负债表": "balance sheets",
    "利润表": "income statements",
    "经济": "economic",
    "新股": "ipo",
    "日历": "calendar",
    "大宗商品": "commodities",
    "汇率": "forex rate",
    "外汇": "forex",
    "相关性": "correlations",
    "期限曲线": "curve",
    "快照": "snapshot",
    "实时": "live",
    "最新": "latest",
    "当前": "now",
    "时刻": "at time",
    "一批": "batch",
    "批量": "batch",
    "排名": "rank",
    "排行": "rank",
    "分桶": "bucket",
    "概览": "overview",
    "统计": "statistics",
    "资金流": "flow",
    "技术指标": "technical indicator",
    "空头": "shorts",
    "做空": "shorts",
    "卖空": "shorts",
    "卖空比例": "shorts volume ratio",
    "做空比例": "shorts volume ratio",
    "国会": "congress",
    "内幕": "insider",
    "利率": "rates",
}
_PHRASE = re.compile("|".join(sorted(_WORDS, key=len, reverse=True)))
_NORMAL = {
    "stock": "stocks",
    "equities": "stocks",
    "equity": "stocks",
    "option": "options",
    "indices": "index",
    "future": "futures",
    "institutional": "institutions",
    "historical": "history",
    "trade": "trades",
    "contracts": "contract",
    "quotes": "quote",
    "commodity": "commodities",
    "prices": "price",
    "minute": "1m",
    "ticker": "ticker",
    "realtime": "live",
    "ohlcv": "ohlc",
    "greek": "greeks",
    "expirations": "expiration",
}
_STOP = {"the", "a", "to", "by", "for", "on", "an", "of", "and", "one", "with", "in", "is", "get", "show", "my", "no"}


def tokens(words: str) -> set[str]:
    return {_NORMAL.get(x, x) for x in re.findall(r"[a-z0-9]+", words.lower()) if x not in _STOP}


def concepts(words: str) -> set[str]:
    phrase = re.sub(r"k\s*线", "k线", words.lower())
    wanted = tokens(_PHRASE.sub(lambda match: " " + _WORDS[match.group()] + " ", phrase))
    if {"gamma", "exposure"} <= wanted:
        wanted.add("gex")
    if "gex" in wanted and {"current", "live", "now", "latest"} & wanted:
        wanted.add("live")
    if "implied" in wanted:
        wanted.add("iv")
    if (
        "options" in wanted
        and "chain" in wanted
        and not wanted.intersection({"history", "greeks", "ohlc", "trades", "value", "expiry"})
    ):
        wanted.add("snapshot")
    if "spot" in wanted and not wanted.intersection({"forex", "rate", "index", "options", "futures"}):
        wanted.update({"stocks", "quote"})
    if {"stocks", "price"} <= wanted and not wanted.intersection({"index", "ticks", "history"}):
        wanted.add("quote")
    if "bars" in wanted and not wanted.intersection({"options", "futures", "contract", "flow"}):
        wanted.add("stocks")
    if "flow" in wanted and not wanted.intersection({"contract", "ticker", "overview", "bucket", "insider"}):
        wanted.add("trades")
    if "flow" in wanted and "contract" not in wanted and {"overview", "bucket"} & wanted:
        wanted.add("ticker")
    if "index" in wanted and "price" in wanted and {"latest", "current"} & wanted:
        wanted.add("now")
    return wanted


def rank(wanted: set[str], entry: dict[str, str]) -> tuple[int, int]:
    name = tokens(entry["operationId"] or entry["path"])
    summary = tokens(entry["summary"]) | tokens(entry["path"])
    if "quote" in name and "options" in name and "history" not in name:
        name.add("contract")
        if entry["operationId"].endswith(".quotes"):
            name.add("batch")
    if "flow" in name:
        summary.add("options")
    matched = len(wanted & (name | summary))
    # Prefer explicit domain + resource names over an incidental mention in a long summary.
    score = 8 * len(wanted & name) + 2 * len(wanted & (summary - name)) - len(name - wanted)
    return score, matched
