"""One set of decisions for a logical HTTP request, with one reservation per wire attempt."""

from __future__ import annotations

import logging
import math
import random
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from .budget import Budget, BudgetExceeded
from .errors import ApiError, ConnectionFailed
from .operations import identify
from .response import decode_response, to_error

if TYPE_CHECKING:
    from .transport import _Remembered

STILL_FAILING = (
    "Still failing after several retries. Some live data is unavailable while the market is closed. "
    "Check market hours before trying again."
)


def _explained(failure: ApiError | ConnectionFailed, repeated: bool) -> ApiError | ConnectionFailed:
    if repeated and isinstance(failure, ApiError) and failure.status >= 500:
        failure.hint = " ".join(filter(None, (STILL_FAILING, failure.hint)))
    return failure


class Request:
    def __init__(
        self,
        method: str,
        path: str,
        params: dict[str, str] | None,
        body: Any,
        anonymous: bool,
        repeatable: bool | None,
        budget: Budget,
        cache: _Remembered,
        observe: Callable[[Any, ApiError | None], None],
        retries: int,
        max_wait: float,
        deadline: float | None = None,
    ):
        self.method, self.path = method.upper(), path
        self.params, self.body = params or {}, body
        self.budget, self.anonymous = budget, anonymous
        self.operation = identify(self.method, path)
        self.repeat = self.method == "GET" if repeatable is None else repeatable
        self.key = (
            (path, anonymous, tuple(sorted(self.params.items()))) if self.method == "GET" and body is None else None
        )
        self.cache, self.observe = cache, observe
        self.wait_left, self._retries = max_wait, retries
        self._failures = 0
        self._deadline = time.monotonic() + deadline if deadline is not None else math.inf

    def time_left(self) -> float:
        return min(self.budget.time_left(), self._deadline - time.monotonic())

    @contextmanager
    def attempt(self) -> Iterator[dict[str, str]]:
        self._known = self.cache.get(self.key) if self.key else None
        self._status: int | None = None
        self._result: Any = None
        # Re-read discovery after queueing or sleeping. A cancelled send may already be billed.
        ticket = self.budget.reserve(self.budget.account.price(self.operation, self.params))
        try:
            yield {"If-None-Match": self._known[0]} if self._known else {}
        finally:
            ticket.finish(self._status, self._result)

    def read(self, response: Any) -> Any:
        status = self._status = response.status_code
        self.cache.notice(response.headers)
        cached = status == 304 and self._known is not None
        if not cached and not (200 <= status < 300 and status != 202):
            error = to_error(response)
            self.observe(response.headers, error)
            raise error
        self.observe(response.headers, None)
        result = self._result = decode_response(response, self._known[1] if cached and self._known else None)
        if self.key and not cached:
            self.cache.put(self.key, response)
        if self.operation == "meta.discover" and isinstance(result, dict) and isinstance(result.get("data"), dict):
            self.budget.account.update(result["data"])
        return result

    def disconnected(self, error: Exception) -> ConnectionFailed:
        failure = ConnectionFailed(f"{self.method} {self.path} failed: {type(error).__name__}")
        failure.__cause__ = error
        return failure

    def pause(self, failure: ApiError | ConnectionFailed) -> float:
        if not self.repeat:
            raise failure
        delay = None
        repeated = self._failures > 0
        if isinstance(failure, ApiError):
            if failure.recoverable is False or failure.status == 404:
                raise failure
            delay = failure.retry_after
            if delay is None and failure.status not in (502, 503, 504):
                raise failure
        # Rate limits and pending data clear with time. A failure may not, so its retries are counted
        # even when the server names a delay. Futures snapshots answer 503 while the market is closed.
        if delay is None or (isinstance(failure, ApiError) and failure.status >= 500):
            if self._failures >= self._retries:
                raise _explained(failure, repeated)
            delay = 2.0**self._failures if delay is None else delay
            self._failures += 1
        pause = max(delay, 0.5) + random.uniform(0, 0.5)
        if not math.isfinite(pause) or pause > self.wait_left or pause >= self.time_left():
            raise _explained(failure, repeated)
        if reason := self.budget.refusal(self.budget.account.price(self.operation, self.params)):
            raise BudgetExceeded(reason) from failure
        code = failure.code if isinstance(failure, ApiError) else "connection_failed"
        logging.getLogger("nightwatch_data").info("%s %s: %s, retrying in %.2fs", self.method, self.path, code, pause)
        self.wait_left -= pause
        return pause
