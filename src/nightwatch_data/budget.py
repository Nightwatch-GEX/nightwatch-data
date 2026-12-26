"""Reserve worst-case units immediately before each network attempt, including retries."""

from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass
from typing import Any

from .errors import NightwatchError
from .pricing import Account, Price


class BudgetExceeded(NightwatchError):
    """Local refusal. No further network attempt was started."""

    def __init__(self, reason: str) -> None:
        self.code = reason
        super().__init__(reason)


@dataclass(frozen=True)
class Usage:
    requests: int
    units: int
    pending: int
    uncertain: int
    remaining_units: int | None
    remaining_requests: int | None


def _remaining(limit: int | None, used: int) -> int | None:
    return None if limit is None else max(0, limit - used)


def _limit(value: int | None) -> None:
    if value is not None and (type(value) is not int or value < 0):
        raise ValueError("Limits must be nonnegative integers")


class Budget:
    """One client account and optional stricter task limits. All amounts are local estimates."""

    def __init__(
        self,
        max_units: int | None = None,
        max_requests: int | None = None,
        *,
        timeout: float | None = None,
        parent: Budget | None = None,
    ) -> None:
        _limit(max_units)
        _limit(max_requests)
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("timeout must be positive and finite")
        self.account: Account = parent.account if parent else Account()
        self._max_units, self._max_requests = max_units, max_requests
        self._requests = self._units = self._pending = self._uncertain = 0
        self.deadline = time.monotonic() + timeout if timeout is not None else None
        # One short lock covers parent + children across synchronous callers and the async feed.
        # No lock survives a process and none is held over I/O.
        self._lock: threading.Lock = parent._lock if parent else threading.Lock()
        self._parents: tuple[Budget, ...] = (parent, *parent._parents) if parent else ()

    @property
    def usage(self) -> Usage:
        with self._lock:
            total = self._units + self._pending + self._uncertain
            return Usage(
                self._requests,
                self._units,
                self._pending,
                self._uncertain,
                _remaining(self._max_units, total),
                _remaining(self._max_requests, self._requests),
            )

    def time_left(self) -> float:
        if self.deadline is None:
            return math.inf
        return max(0.0, self.deadline - time.monotonic())

    def _check(self, price: Price | None) -> None:
        if self.time_left() <= 0:
            raise BudgetExceeded("deadline")
        if self._max_requests is not None and self._requests >= self._max_requests:
            raise BudgetExceeded("request_limit")
        if self._max_units is not None:
            if price is None:
                raise BudgetExceeded("unknown_cost")
            if price.changed:
                raise BudgetExceeded("pricing_changed")
            if self._units + self._pending + self._uncertain + price.units > self._max_units:
                raise BudgetExceeded("unit_limit")

    def refusal(self, price: Price | None) -> str | None:
        with self._lock:
            for scope in (self, *self._parents):
                try:
                    scope._check(price)
                except BudgetExceeded as error:
                    return error.code
        return None

    def reserve(self, price: Price | None) -> Reservation:
        scopes = (self, *self._parents)
        with self._lock:
            for scope in scopes:
                scope._check(price)
            for scope in scopes:
                scope._requests += 1
                scope._pending += price.units if price else 0
        return Reservation(scopes, price)


class Reservation:
    def __init__(self, scopes: tuple[Budget, ...], price: Price | None):
        self._scopes = scopes
        self._price = price

    def finish(self, status: int | None, result: Any = None) -> None:
        """An incomplete send may already be charged. A non-200 response is free."""
        if not self._price:
            return
        ceiling = self._price.units
        actual = self._price.charged(result) if status == 200 else 0
        with self._scopes[0]._lock:
            for scope in self._scopes:
                scope._pending -= ceiling
                scope._units += actual
                if status is None:
                    scope._uncertain += ceiling
