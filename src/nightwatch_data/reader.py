"""Bounded per-reader delivery. No subscriber can block the shared receive loop."""

from __future__ import annotations

import asyncio
import math
import time
from collections import OrderedDict
from collections.abc import AsyncIterator
from copy import deepcopy
from typing import TYPE_CHECKING, Any, cast

from .errors import StreamError
from .events import Delivery, Event, ReaderStatus
from .selectors import Key

if TYPE_CHECKING:
    from .feed import Feed


class Subscription:
    """A single consumer. Prefer async with so breaking an iteration releases its selectors immediately."""

    def __init__(
        self,
        feed: Feed,
        keys: tuple[Key, ...],
        scope: str,
        delivery: Delivery,
        queue_size: int,
        max_bytes: int,
        max_lag: float,
    ) -> None:
        if delivery not in ("events", "latest") or (delivery == "latest" and keys[0].channel == "flow"):
            raise ValueError("Use events for ordered batches, including Flow")
        if (
            any(type(v) is not int or v < 1 for v in (queue_size, max_bytes))
            or max_lag <= 0
            or not math.isfinite(max_lag)
        ):
            raise ValueError("Queue limits must be positive and finite")
        self._feed = feed
        self.give_up_after: float | None = feed.give_up_after
        self.started_at = time.monotonic()
        self.keys, self.scope, self.delivery = keys, scope, delivery
        self._size, self._max_bytes, self._max_lag = queue_size, max_bytes, max_lag
        self._queue: OrderedDict[object, tuple[float, int, dict[str, Any]]] = OrderedDict()
        self._bytes = self._merged = self._gaps = 0
        self._wake: asyncio.Event | None = None
        self._closed = False
        self._pin = False  # A local server pins the desired scope but has no consumer queue of its own.
        self._error: StreamError | None = None
        self._reading = False

    async def __aenter__(self) -> Subscription:
        if self._closed:
            raise StreamError("closed", "This subscription has ended")
        if self._wake is None:
            self.started_at = time.monotonic()
            self._wake = asyncio.Event()
            try:
                self._feed._attach(self)
            except BaseException:
                self._wake = None
                raise
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def __aiter__(self) -> AsyncIterator[Event]:
        return self

    async def __anext__(self) -> Event:
        if self._reading:
            raise RuntimeError("Use a separate subscription for each reader")
        if self._wake is None and not self._closed:
            await self.__aenter__()
        self._reading = True
        try:
            while not self._queue and not self._closed:
                assert self._wake is not None
                self._wake.clear()
                await self._wake.wait()
            if self._queue and self._lag() > self._max_lag:
                self._overflow()
            if self._error and not self._queue:
                raise self._error
            if not self._queue:
                raise StopAsyncIteration
            _, (_, size, message) = self._queue.popitem(last=False)
            self._bytes -= size
            return cast(Event, deepcopy(message))
        finally:
            self._reading = False

    def _lag(self) -> float:
        return time.monotonic() - next(iter(self._queue.values()))[0] if self._queue else 0.0

    def status(self) -> ReaderStatus:
        return ReaderStatus(
            len(self._queue),
            self._bytes,
            self._lag(),
            self._merged,
            self._gaps,
            self._closed,
            self._error.code if self._error else None,
        )

    def _discard(self, key: Key) -> None:
        previous = self._queue.pop(key, None)
        if previous is not None:
            self._bytes -= previous[1]
            self._merged += 1

    def _extension(self, frame: dict[str, Any], size: int) -> None:
        """Typed readers expose only the documented event union."""

    def _push(self, event: dict[str, Any], size: int, key: Key | None = None) -> None:
        if self._closed or self._pin:
            return
        if event["type"] in ("gap", "resync"):
            self._gaps += 1
        if self.delivery == "latest" and key is not None:
            self._discard(key)
        else:
            key = None
        if len(self._queue) >= self._size or self._bytes + size > self._max_bytes or self._lag() > self._max_lag:
            self._overflow()
            return
        self._queue[key or object()] = (time.monotonic(), size, event)
        self._bytes += size
        assert self._wake is not None
        self._wake.set()

    def _overflow(self) -> None:
        self._gaps += 1
        self._stop(
            StreamError("too_slow", "Local reader exceeded its queue limit. Undelivered messages were discarded.")
        )

    def _stop(self, error: StreamError | None = None, *, drain: bool = False) -> None:
        if not drain:
            self._queue.clear()
            self._bytes = 0
        if self._closed:
            return
        self._closed, self._error = True, error
        if self._wake is not None:
            self._wake.set()
            self._feed._detach(self)

    async def close(self) -> None:
        self._stop()

    async def replace_filter(self, conditions: dict[str, Any]) -> None:
        """Explicitly change a sole Flow subscription. A refused change leaves the previous scope live."""
        await self._feed._replace(self, conditions)
