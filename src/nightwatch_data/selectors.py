"""One identity per symbol, instrument or metric. Flow is one account-wide filter."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, get_args

from .events import Channel, FuturesChannel
from .operations import occ

FUTURES = frozenset(get_args(FuturesChannel))
CHANNELS = frozenset(get_args(Channel))
# The server decides which roots are listed. Check only shape and confirmed mappings here.
_PRODUCT = r"[0-9]*[A-Z][A-Z0-9]*"
_CONTRACT = re.compile(rf"({_PRODUCT})[FGHJKMNQUVXZ][0-9][0-9]?")
_LISTS = {"tickers", "contract_symbols", "expirations", "rights", "sides", "strategies"}
_BOUNDS = {"min_premium_usd", "max_premium_usd", "min_contracts", "max_contracts"}


@dataclass(frozen=True)
class Key:
    channel: str
    symbol: str = ""
    metric: str = ""
    # Preserve caller spelling and request boundaries on raw streams without splitting identical selectors.
    wire: str = field(default="", compare=False)
    options: str = field(default="{}", compare=False)
    batch: object = field(default=None, compare=False)

    @property
    def field(self) -> str:
        if self.channel in FUTURES:
            return "contracts" if product_of(self.symbol) else "products"
        return "contracts" if self.channel == "option-quotes" else "tickers"


def product_of(contract: str) -> str | None:
    match = _CONTRACT.fullmatch(contract)
    return match[1] if match else None


def _instruments(channel: str, products: Iterable[str] | None, contracts: Iterable[str] | None) -> Iterable[Key]:
    for values, product in ((products, True), (contracts, False)):
        if values is None:
            continue
        if isinstance(values, str):
            raise ValueError("Expected a collection of products or contracts")
        for item in values:
            value = item.strip().upper()
            if product:
                valid = re.fullmatch(_PRODUCT, value) is not None and product_of(value) is None
            else:
                valid = product_of(value) is not None
            if not valid:
                raise ValueError("Use products for futures roots and contracts for dated futures symbols")
            yield Key(channel, value)


def identity(channel: str, value: str) -> str:
    """Map a wire selector to the identity used by confirmations and market rows."""
    if channel == "stock-trades" and value == "BRKB":
        return "BRK.B"
    return value.upper() if channel == "option-quotes" else value


def symbol(channel: str, item: str) -> str:
    value = identity(channel, item.strip().upper())
    if channel == "option-quotes":
        return occ(value)
    pattern = r"[A-Z]{1,5}" if channel in {"pulse", "heatmap"} else r"[A-Z][A-Z0-9]*(\.[A-Z0-9]+)*"
    if not re.fullmatch(pattern, value) or len(value) > 12:
        raise ValueError(f"Invalid ticker for {channel}")
    return value


def selectors(
    channel: str,
    tickers: Iterable[str] | None = None,
    contracts: Iterable[str] | None = None,
    metric: str | None = None,
    products: Iterable[str] | None = None,
) -> tuple[Key, ...]:
    if channel not in CHANNELS:
        raise ValueError(f"Unsupported channel {channel}")
    if metric is not None and (channel != "heatmap" or metric not in ("gex", "vex")):
        raise ValueError("Only heatmap accepts metric='gex' or 'vex'")
    if channel in FUTURES:
        if tickers is not None:
            raise ValueError("Use products or contracts for futures")
        chosen = tuple(dict.fromkeys(_instruments(channel, products, contracts)))
        if not 1 <= len(chosen) <= 20:
            raise ValueError("Expected 1-20 futures products or contracts")
        return chosen
    if products is not None:
        raise ValueError("Only futures accept products")
    if channel == "flow":
        if tickers is not None or contracts is not None:
            raise ValueError("Use filter={'tickers': [...]} for Flow")
        return (Key(channel),)
    if channel == "option-quotes":
        if tickers is not None:
            raise ValueError("Use contracts for option-quotes")
        items = contracts
    else:
        if contracts is not None:
            raise ValueError(f"Use tickers for {channel}")
        items = tickers
    if items is None or isinstance(items, str):
        raise ValueError("Expected a nonempty collection of symbols")
    selected = metric or ("gex" if channel == "heatmap" else "")
    keys = tuple(dict.fromkeys(Key(channel, symbol(channel, item), selected) for item in items))
    if not keys or len(keys) > (200 if channel == "option-quotes" else 20):
        raise ValueError("Empty selection or too many symbols in one subscription")
    return keys


def flow_filter(value: dict[str, Any] | None) -> str:
    if value is None:
        return "{}"
    if not isinstance(value, dict) or set(value) - _LISTS - _BOUNDS - {"kind"}:
        raise ValueError("Invalid Flow filter")
    if value.get("kind", "all") not in ("order", "package", "all"):
        raise ValueError("Invalid Flow kind")
    normalized = dict(value)
    for key in _LISTS & value.keys():
        items = value[key]
        if (
            not isinstance(items, (tuple, list))
            or not 1 <= len(items) <= 50
            or not all(isinstance(x, str) and x.strip() for x in items)
        ):
            raise ValueError(f"Expected 1-50 {key}")
        if key == "contract_symbols":
            items = [occ(x, prefix=True) for x in items]
        if key in ("tickers", "sides", "rights"):
            items = [x.upper() for x in items]
        normalized[key] = sorted(set(items))
    for key in _BOUNDS & value.keys():
        number = value[key]
        if type(number) not in (int, float) or not math.isfinite(number) or number < 0:
            raise ValueError(f"Invalid {key}")
        if key.endswith("contracts") and type(number) is not int:
            raise ValueError("Contracts must be whole numbers")
    for bound in ("premium_usd", "contracts"):
        if value.get("min_" + bound, 0) > value.get("max_" + bound, math.inf):
            raise ValueError("Minimum exceeds maximum")
    return json.dumps(normalized, sort_keys=True)
