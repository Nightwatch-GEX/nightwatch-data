"""Track content time separately from receipt, heartbeat, publication and recovery."""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .events import Latest
from .selectors import FUTURES, Key

_SOURCE = {
    "heatmap": "source_at",
    "option-quotes": "quoted_at",
    "stock-trades": "reported_at",
    "index-price": "as_of",
    "flow": "occurred_at",
    **{name: "event_at" for name in FUTURES},
}


def utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def _timestamp(value: str | None) -> float | None:
    if not value:
        return None
    try:
        # Futures carry nine fractional digits. Keep the original for ordering and public output.
        if len(value) == 30 and value.endswith("Z") and value[19] == ".":
            value = value[:26] + "Z"
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        return None
    return parsed.timestamp() if parsed.tzinfo else None


@dataclass(eq=False)
class State:
    key: Key
    status: str = "pending"
    reason: str | None = None
    mode: str | None = None
    mapping: tuple[str, str] | None = None
    value: dict[str, Any] | None = None
    received: str | None = None
    disconnected_at: str | None = None
    source: str | None = None
    stamp: float | None = None
    gaps: int = 0
    retry_at: float = 0
    last_frame: dict[str, Any] | None = None

    def clear(self, status: str, reason: str | None = None) -> None:
        self.status, self.reason = status, reason
        self.disconnected_at = None
        self.value = self.last_frame = None
        self.source = self.stamp = self.received = None
        self.mode = self.mapping = None
        self.retry_at = 0

    def update(self, data: dict[str, Any], received: str, frame: dict[str, Any]) -> bool:
        source = data.get(_SOURCE.get(self.key.channel, ""))
        stamp = _timestamp(source)
        if self.key.channel in ("stock-trades", "index-price") and self.stamp is not None:
            if stamp is None or stamp < self.stamp:
                return False  # Still deliver the original ordered batch.
        if self.key.channel in FUTURES and self.stamp is not None:
            if (
                stamp is None
                or stamp < self.stamp
                or (stamp == self.stamp and source and self.source and source < self.source)
            ):
                return False
        self.value, self.received = data, received
        self.source, self.stamp = source, stamp
        self.status, self.reason = "active", None
        self.last_frame = frame if self.key.channel in ("pulse", "heatmap") else None
        return True

    def latest(self, max_age: float | None = None, require_live: bool = False) -> Latest:
        if max_age is not None and (not math.isfinite(max_age) or max_age < 0):
            raise ValueError("max_age must be finite and nonnegative")
        reason = self.reason
        age = time.time() - self.stamp if self.stamp is not None else None
        if self.status != "active" or self.value is None:
            reason = reason or self.status
        elif self.key.channel == "pulse" and self.value.get("state") != "fresh":
            reason = self.value.get("state") or "unknown_state"
        elif require_live and self.key.channel == "option-quotes" and self.mode != "live":
            reason = "snapshot" if self.mode == "snapshot" else "mode_unknown"
        elif age is not None and age < -1:
            reason = "clock_skew"
        elif max_age is not None:
            if age is None:
                reason = "source_unknown"
            elif age > max_age:
                reason = "stale"
        complete = not self.gaps and self.key.channel != "flow" and self.status == "active"
        return Latest(
            reason is None,
            reason,
            deepcopy(self.value),
            self.source,
            age,
            self.received,
            self.mode,
            self.gaps,
            complete,
        )


class FlowBook:
    """Only the most recent locally observed orders. No inference of historical completeness."""

    def __init__(self, limit: int = 1000) -> None:
        self._limit = limit
        self._rows: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
        self.evicted = 0
        self.unkeyed = 0

    def clear(self) -> None:
        self._rows.clear()

    def update(self, rows: list[dict[str, Any]]) -> None:
        for row in rows:
            if not row.get("session_date") or not row.get("aggregate_id"):
                self.unkeyed += 1
                continue
            key = (row["session_date"], row["aggregate_id"])
            self._rows[key] = row
            self._rows.move_to_end(key)
            if len(self._rows) > self._limit:
                self._rows.popitem(last=False)
                self.evicted += 1

    def rows(self, where: Callable[[dict[str, Any]], bool] | None = None) -> list[dict[str, Any]]:
        # Apply local filters at read time so an update can remove an order from a narrower view.
        return [row for row in deepcopy(list(self._rows.values())) if where is None or where(row)]
