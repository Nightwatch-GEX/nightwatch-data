"""Single-loop admission. Never hold a global slot while waiting for a Flow slot or a retry."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from .errors import ApiError, NightwatchError


@dataclass(eq=False)
class _Waiter:
    flow: bool
    priority: int
    ready: asyncio.Future[None]


class Scheduler:
    def __init__(self, concurrency: int, rpm: int, max_queue: int):
        if any(type(x) is not int or x <= 0 for x in (concurrency, rpm, max_queue)):
            raise ValueError("concurrency, rpm and max_queue must be positive integers")
        self._capacity = self.concurrency = concurrency
        self._ceiling = self.rpm = rpm
        self.max_queue = max_queue
        self.active = 0
        self._flow_active = False
        self._tokens = float(rpm)
        self._updated = time.monotonic()
        self._retry_at = 0.0
        self._queue: list[_Waiter] = []
        self._timer: asyncio.TimerHandle | None = None
        self._preferred = 0

    @property
    def queued(self) -> int:
        return len(self._queue)

    def status(self) -> dict[str, int | float]:
        return {
            "active": self.active,
            "queued": self.queued,
            "concurrency": self.concurrency,
            "max_queue": self.max_queue,
            "rpm": self.rpm,
            "cooldown_seconds": max(0.0, self._retry_at - time.monotonic()),
        }

    def _refill(self, now: float) -> None:
        self._tokens = min(self.rpm, self._tokens + (now - self._updated) * self.rpm / 60)
        self._updated = now

    def configure(self, quota: dict[str, Any]) -> None:
        self._refill(time.monotonic())
        for key, bound, attr in (("in_flight_max", self._capacity, "concurrency"), ("rpm_limit", self._ceiling, "rpm")):
            value = quota.get(key)
            if type(value) is int and value > 0:
                setattr(self, attr, min(bound, value))
        self._tokens = min(self._tokens, self.rpm)
        if isinstance(quota.get("rpm_remaining"), int):
            self._tokens = max(0, min(self._tokens, quota["rpm_remaining"]))

    def observe(self, headers: Any, error: ApiError | None) -> None:
        self._refill(time.monotonic())
        left = headers.get("X-RateLimit-Remaining", "")
        limit = headers.get("X-RateLimit-Limit", "")
        if limit.isdecimal() and int(limit) > 0:
            self.rpm = min(int(limit), self._ceiling)
        if left.isdecimal():
            self._tokens = min(self._tokens, int(left))
        if error and error.status == 429 and error.code == "RATE_LIMITED":
            self._retry_at = max(self._retry_at, time.monotonic() + (error.retry_after or 60 / self.rpm))

    def _pump(self) -> None:
        if self._timer:
            self._timer.cancel()
            self._timer = None
        now = time.monotonic()
        self._refill(now)
        while self.active < self.concurrency and self._queue:
            eligible = [w for w in self._queue if not w.ready.done() and not (w.flow and self._flow_active)]
            if not eligible:
                return
            wait = max(self._retry_at - now, (1 - self._tokens) * 60 / self.rpm)
            if wait > 0:
                self._timer = asyncio.get_running_loop().call_later(wait, self._pump)
                return
            # Prefer credentials and interactive requests. Every fifth grant serves the oldest eligible waiter.
            chosen = eligible[0] if self._preferred >= 4 else min(eligible, key=lambda w: w.priority)
            self._preferred = 0 if chosen is eligible[0] else self._preferred + 1
            self._queue.remove(chosen)
            self.active += 1
            self._flow_active |= chosen.flow
            self._tokens -= 1
            chosen.ready.set_result(None)

    @asynccontextmanager
    async def slot(self, path: str, background: bool = False) -> AsyncIterator[None]:
        if self.queued >= self.max_queue:
            raise NightwatchError("Local request queue is full")
        priority = 0 if path == "/v1/stream/token" else 2 if background else 1
        waiter = _Waiter(path.startswith("/v1/flow/"), priority, asyncio.get_running_loop().create_future())
        self._queue.append(waiter)
        self._pump()
        try:
            await waiter.ready
            yield
        finally:
            if waiter in self._queue:
                self._queue.remove(waiter)
            else:
                self.active -= 1
                if waiter.flow:
                    self._flow_active = False
            self._pump()
