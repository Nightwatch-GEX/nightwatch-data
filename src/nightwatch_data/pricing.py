"""Evaluate the public billing rules bundled with the operation catalog."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any

from .operations import definitions


@dataclass(frozen=True)
class Price:
    units: int
    precheck: int
    kind: str = "fixed"
    field: str = ""
    per: int = 1
    minimum: int = 0
    changed: bool = False

    def charged(self, reply: Any) -> int:
        if not isinstance(reply, dict):
            return self.units
        data = reply.get("data")
        if self.kind == "nonempty":
            return 0 if data == [] else self.units
        if self.kind == "grant" and isinstance(data, dict):
            value = data.get("charged_units")
            return value if type(value) is int and 0 <= value <= self.units else self.units
        if self.kind not in ("rows", "contracts"):
            return self.units
        rows = data if not self.field else data.get(self.field) if isinstance(data, dict) else None
        if not isinstance(rows, list):
            return self.units
        return max(self.minimum, (len(rows) + self.per - 1) // self.per)


def estimate(name: str | None, params: dict[str, str], weight: int | None = None) -> Price | None:
    rule = (definitions().get(name or "") or {}).get("billing")
    if not rule:
        return None
    kind, base = rule["kind"], rule["weight"]
    if kind == "fixed":
        units = max(base, weight or 0)
        return Price(units, units)
    # A scalar weight cannot describe a change in a per-row formula.
    changed = weight is not None and weight != base
    if kind in ("nonempty", "grant"):
        return Price(base, base, kind, changed=changed)
    if kind == "contracts":
        if not params.get("contracts"):
            return None
        count = len(params["contracts"].split(","))
        return Price(count, count, kind, "quotes", changed=changed)
    if kind != "rows":
        return None
    try:
        limit = int(params.get("limit", rule["default_limit"]))
        if not 1 <= limit <= rule["max_limit"]:
            return None
        ceiling = precheck = limit
        if "per_day" in rule:
            days = (date.fromisoformat(params["to"]) - date.fromisoformat(params["from"])).days + 1
            if days < 1:
                return None
            window = days * (1 if params.get("interval") == "1d" else rule["per_day"])
            ceiling = min(limit, window)
            precheck = window if rule["entire_window"] else ceiling
    except (KeyError, ValueError, OverflowError):
        return None
    per, minimum = rule["per"], rule.get("minimum", 0)
    return Price(
        max(minimum, (ceiling + per - 1) // per),
        max(minimum, (precheck + per - 1) // per),
        kind,
        rule.get("field", ""),
        per,
        minimum,
        changed,
    )


class Account:
    """A client-scoped discovery snapshot. Retain no account identity or caller-owned dictionaries."""

    def __init__(self) -> None:
        self._snapshot: tuple[dict[str, dict[str, Any]], int | None] = ({}, None)

    def update(self, data: dict[str, Any]) -> None:
        details = {
            item["command"]: {key: item[key] for key in ("weight", "available") if key in item}
            for item in data.get("capabilities_detail") or []
        }
        self._snapshot = details, (data.get("quota") or {}).get("monthly_remaining")

    def available(self, name: str) -> bool | None:
        return self._snapshot[0].get(name, {}).get("available")

    @property
    def remaining(self) -> int | None:
        return self._snapshot[1]

    def price(self, name: str | None, params: dict[str, str]) -> Price | None:
        weight = self._snapshot[0].get(name or "", {}).get("weight")
        return estimate(name, params, weight if type(weight) is int else None)
