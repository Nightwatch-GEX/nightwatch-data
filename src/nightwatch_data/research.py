"""Search and plan locally. Search terms are never executed as requests."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from .budget import Budget
from .catalog import Catalog
from .errors import NightwatchError
from .operations import Bound, bind, definitions
from .pricing import Account, Price
from .response import observed


@dataclass(frozen=True)
class Plan:
    operation: str
    allowed: bool
    reason: str | None
    units: int | None
    precheck: int | None
    available: bool | None
    missing: tuple[str, ...]
    hint: str | None
    _arguments: tuple[tuple[str, str], ...] = field(repr=False)
    _owner: object = field(repr=False, compare=False)

    def summary(self) -> dict[str, Any]:
        return {
            "operation": self.operation,
            "allowed": self.allowed,
            "reason": self.reason,
            "units": self.units,
            "precheck": self.precheck,
            "available": self.available,
            "missing": list(self.missing),
            "hint": self.hint,
            "parameters": dict(self._arguments),
        }


def readable(name: str) -> bool:
    op = definitions().get(name)
    return bool(op and op["method"] == "GET" and not name.startswith(("meta.", "stream.")) and name != "flow.files")


@lru_cache(maxsize=1)
def _local() -> Catalog:
    catalog = Catalog()
    catalog.load(
        {
            "paths": {
                op["path"]: {"get": {**op, "operationId": name}} for name, op in definitions().items() if readable(name)
            }
        }
    )
    return catalog


def missing(name: str, params: dict[str, Any]) -> tuple[str, ...]:
    return tuple(
        p["name"]
        for p in definitions()[name]["parameters"]
        if p.get("required")
        and params.get(p["name"]) is None
        and not (p["name"] == "from" and params.get("from_") is not None)
    )


def search(words: str, limit: int, account: Account) -> list[dict[str, Any]]:
    if limit < 1:
        return []
    candidates = _local().find(words, limit=1000)
    result: list[dict[str, Any]] = []
    for entry in candidates:
        name = entry["operationId"]
        enabled = account.available(name)
        result.append({**entry, "available": enabled, "required": list(missing(name, {}))})
    # Keep exact matches visible, including those the account cannot use.
    result.sort(key=lambda item: item["available"] is False)
    return result[:limit]


def refusal(name: str, price: Price | None, budget: Budget) -> str | None:
    if budget.account.available(name) is False:
        return "unavailable"
    if price is None:
        return "unknown_cost"
    if price.changed:
        return "pricing_changed"
    remaining = budget.account.remaining
    if isinstance(remaining, int) and price.precheck > remaining:
        return "account_precheck"
    return budget.refusal(price)


def prepare(name: str, params: dict[str, Any], budget: Budget, owner: object) -> tuple[Plan, Bound | None]:
    from .operations import text

    arguments: tuple[tuple[str, str], ...] = ()
    absent: tuple[str, ...] = ()
    reason: str | None = None
    hint: str | None = None
    bound: Bound | None = None
    price = None
    if not readable(name):
        reason = "not_allowed" if name in definitions() else "unknown_operation"
    elif absent := missing(name, params):
        reason = "missing_parameters"
    else:
        try:
            bound = bind(name, params)
        except (TypeError, ValueError, OverflowError) as error:
            reason, hint = "invalid_parameters", str(error)
        else:
            arguments = tuple((key, text(value)) for key, value in params.items() if value is not None)
            price = budget.account.price(name, dict(bound.query))
            reason = refusal(name, price, budget)
            if price and price.changed:
                price = None
    return Plan(
        name,
        reason is None,
        reason,
        price.units if price else None,
        price.precheck if price else None,
        budget.account.available(name),
        absent,
        hint,
        arguments,
        owner,
    ), bound


def compact(reply: Any, rows: int) -> dict[str, Any]:
    if not isinstance(reply, dict) or "data" not in reply:
        raise NightwatchError("Expected a JSON data response")
    meta = reply.get("_meta") or {}
    if not isinstance(meta, dict):
        raise NightwatchError("Invalid response metadata")
    clipped = False

    def trim(data: Any) -> Any:
        nonlocal clipped
        if isinstance(data, list):
            clipped |= len(data) > rows
            return [trim(item) for item in data[:rows]]
        if isinstance(data, dict):
            return {
                key: trim(value)
                for key, value in data.items()
                if not re.search(r"^(token|access_token|signed_url|api_key|download_url)$", key, re.I)
            }
        return data

    data = trim(reply.get("data"))
    info = observed(reply)
    result = {"data": data, "_meta": trim(meta), "client_truncated": clipped}
    if info is not None:
        result["http"] = {
            "status": info.status,
            "request_id": info.request_id,
            "validated_at": info.validated_at,
            "age_seconds": info.age_seconds,
        }
    return result
