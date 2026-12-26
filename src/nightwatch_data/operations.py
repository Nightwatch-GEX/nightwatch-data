"""Bind a reviewed operation ID without network access. Keep raw requests available."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from functools import lru_cache
from importlib.resources import files
from typing import Any
from urllib.parse import quote, unquote

from .errors import NoMatch

_SECONDS = {
    "stocks.nbbo_history": 5,
    "stocks.prints": 300,
    "stocks.index_price_ticks": 3600,
    "options.contract_prints": 3600,
    "options.contract_trade_greeks": 3600,
}
_DAYS = {"options.contract_bars", "options.contract_quote_history", "macro.risk_free_rates", "stocks.bars"}


def _clock(value: str, *, end: bool = False) -> int:
    if end and value in ("24:00:00", "24:00:00.000"):
        return 86_400_000
    if not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:\.[0-9]{3})?", value):
        raise ValueError("Use US Eastern time in HH:MM:SS or HH:MM:SS.sss format")
    return (int(value[:2]) * 3600 + int(value[3:5]) * 60 + int(value[6:8])) * 1000 + int(value[9:] or 0)


def _window(name: str, query: dict[str, str]) -> None:
    # Static bounds only. The exchange calendar, delayed cutoffs and actual coverage live on the server.
    if name in _SECONDS:
        span = _clock(query["end_time"], end=True) - _clock(query["start_time"])
        if not 0 < span <= _SECONDS[name] * 1000:
            raise ValueError(f"Use a positive same-day window of at most {_SECONDS[name]} seconds")
    elif name in {"stocks.at_time", "stocks.index_at_time", "options.contract_at_time"}:
        _clock(query["time"])
    if name in _DAYS:
        maximum = 366 if name == "stocks.bars" and query.get("interval") == "1d" else 31
        days = (date.fromisoformat(query["to"]) - date.fromisoformat(query["from"])).days + 1
        if not 1 <= days <= maximum:
            raise ValueError(f"Use an inclusive range of 1 to {maximum} calendar days")
    maximum_rows = (definitions().get(name) or {}).get("billing", {}).get("max_limit")
    if maximum_rows and "limit" in query and int(query["limit"]) > maximum_rows:
        raise ValueError(f"Use a limit of at most {maximum_rows} rows per page")


@lru_cache(maxsize=1)
def definitions() -> dict[str, Any]:
    return json.loads(files("nightwatch_data").joinpath("operations.json").read_text(encoding="utf-8"))


@dataclass(frozen=True)
class Bound:
    name: str
    method: str
    path: str
    query: tuple[tuple[str, str], ...]
    body: tuple[tuple[str, str], ...]
    anonymous: bool = False


def text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (list, tuple, set, frozenset)):
        return ",".join(text(item) for item in value)
    return str(value)


def occ(value: str, *, prefix: bool = False) -> str:
    symbol = value.strip().upper().removeprefix("O:")
    root = r"[A-Z0-9.]{1,8}" if prefix else r"[A-Z0-9]{1,6}"
    if not re.fullmatch(root + r"[0-9]{6}[CP][0-9]{8}", symbol) or not int(symbol[-8:]):
        raise ValueError("Expected one exact OCC contract with a positive strike")
    date(int(symbol[-15:-13]) + 2000, int(symbol[-13:-11]), int(symbol[-11:-9]))
    return ("O:" if prefix else "") + symbol


def _value(operation: str, name: str, raw: Any, spec: dict[str, Any]) -> str:
    value = text(raw)
    if not value.strip() or isinstance(raw, Mapping):
        raise ValueError(f"Missing or invalid value for {name}")
    if name == "ticker":
        value = value.upper()
    if name == "contract" and operation.startswith("options."):
        value = occ(value)
    if name == "contracts" and operation == "options.quotes":
        pieces = value.split(",")
        if len(pieces) > 50:
            raise ValueError("options.quotes accepts at most 50 contracts")
        value = ",".join(dict.fromkeys(occ(x) for x in pieces))
    if name == "contract_symbols" and operation == "flow.trades":
        if len(value.split(",")) > 50:
            raise ValueError("flow.trades accepts at most 50 contracts")
        value = ",".join(occ(x, prefix=True) for x in value.split(","))
    if name == "contract_symbol" and operation.startswith("flow."):
        value = occ(value, prefix=True)
    if "pattern" in spec and not re.fullmatch(spec["pattern"], value):
        raise ValueError(f"Invalid {name} for {operation}")
    if "enum" in spec and value not in spec["enum"]:
        raise ValueError(f"{name} must be one of {spec['enum']}")
    if spec.get("type") == "integer" and not re.fullmatch(r"-?[0-9]+", value):
        raise ValueError(f"{name} must be an integer")
    if name == "limit" and int(value) <= 0:
        raise ValueError("limit must be positive")
    if name == "limit" and operation == "flow.trades" and int(value) > 25:
        raise ValueError("flow.trades accepts at most 25 rows per page")
    if spec.get("type") == "number" and not math.isfinite(float(value)):
        raise ValueError(f"{name} must be finite")
    if spec.get("format") == "date" or ("oneOf" in spec and len(value) == 10):
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError(f"Expected YYYY-MM-DD for {name}")
    elif "oneOf" in spec and datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo is None:
        raise ValueError(f"Missing timezone for {name}")
    return value


def bind(name: str, params: Mapping[str, Any], op: dict[str, Any] | None = None) -> Bound:
    op = op or definitions().get(name)
    if op is None:
        raise NoMatch(f"Unknown operation {name!r}. Try find() or refresh_catalog()")
    arguments = dict(params)
    if "from_" in arguments:
        if "from" in arguments:
            raise ValueError("Pass from or from_, not both")
        arguments["from"] = arguments.pop("from_")
    query: dict[str, str] = {}
    body: dict[str, str] = {}
    path = op["path"]
    for field in op["parameters"]:
        key = field["name"]
        raw = arguments.pop(key, None)
        if raw is None:
            if field.get("required"):
                raise ValueError(f"{name} requires {key}")
            continue
        value = _value(name, key, raw, field.get("schema", {}))
        if field["in"] == "path":
            if value in (".", "..") or any(ch in value for ch in "/\\?#%") or not value.isprintable():
                raise ValueError(f"Invalid path parameter {key}")
            path = path.replace("{" + key + "}", quote(value, safe=""))
        elif field["in"] == "query":
            query[key] = value
        else:
            body[key] = value
    if arguments:
        raise ValueError(f"Unknown parameters for {name}: {', '.join(sorted(arguments))}")
    if "from" in query and "to" in query and len(query["from"]) == len(query["to"]) == 10:
        if query["from"] > query["to"]:
            raise ValueError("from must not be after to")
    _window(name, query)
    if not path.startswith("/v1/") or "{" in path or ".." in path.split("/"):
        raise ValueError("Unresolved or invalid operation path")
    return Bound(name, op["method"], path, tuple(query.items()), tuple(body.items()), op.get("anonymous", False))


@lru_cache(maxsize=1)
def _routes() -> list[tuple[str, re.Pattern[str], str]]:
    # Exact paths take precedence over templates such as /{ticker}.
    return [
        (op["method"], re.compile(re.sub(r"\\\{[^/]*?\\\}", "[^/?#]+", re.escape(op["path"]))), name)
        for name, op in sorted(definitions().items(), key=lambda item: "{" in item[1]["path"])
    ]


def identify(method: str, path: str) -> str | None:
    if "%2f" in path.lower():
        return None
    path = unquote(path)
    if any(x in path for x in ("?", "#", "\\", "%", "//")) or set(path.split("/")) & {".", ".."}:
        return None
    return next((name for verb, pattern, name in _routes() if method == verb and pattern.fullmatch(path)), None)


def refreshed(doc: dict[str, Any]) -> dict[str, Any]:
    """New GET operations can be used explicitly, without adding them to the reviewed agent scope."""
    extra = {}
    for path, methods in doc["paths"].items():
        op = methods.get("get", {})
        name = op.get("operationId")
        if name and name not in definitions() and path.startswith("/v1/") and "%" not in path:
            extra[name] = {
                "path": path,
                "method": "GET",
                "anonymous": op.get("security") == [],
                "parameters": [p for p in op.get("parameters", []) if p["in"] in ("path", "query")],
            }
    return extra
