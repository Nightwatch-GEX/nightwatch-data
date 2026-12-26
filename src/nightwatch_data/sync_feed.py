"""Blocking access to the same shared feed. The optional private loop has a single lifetime per client."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Coroutine, Iterable, Iterator
from contextlib import contextmanager
from typing import Any, TypeVar

from .async_transport import AsyncTransport
from .budget import Budget
from .errors import NightwatchError
from .events import Channel, Delivery, Event, Latest, LocalScope, Metric, ReaderStatus
from .feed import Feed
from .local import LocalServer
from .reader import Subscription

_T = TypeVar("_T")


class SyncFeed:
    def __init__(self, key: str, base: str, timeout: float, max_wait: float, retries: int, budget: Budget):
        self._transport = AsyncTransport(key, base, timeout, max_wait, retries, budget, 5, 60, 128, None)
        self._core = Feed(self._transport)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        # Serialize start and close across callers. Delivery itself stays on one event loop.
        self._lock = threading.Lock()
        self._closed = False

    def _run(self, action: Callable[[], Coroutine[Any, Any, _T]]) -> _T:
        with self._lock:
            if self._closed:
                raise NightwatchError("The shared feed is closed")
            if self._loop is None:
                self._loop = asyncio.new_event_loop()
                self._thread = threading.Thread(target=self._loop.run_forever, daemon=True, name="nightwatch-feed")
                self._thread.start()
            future = asyncio.run_coroutine_threadsafe(action(), self._loop)
        try:
            return future.result()
        except BaseException:
            future.cancel()
            raise

    def _inspect(self, read: Callable[[], _T]) -> _T:
        async def call() -> _T:
            return read()

        with self._lock:
            if self._loop is None:
                return read()
        return self._run(call)

    def subscribe(
        self,
        channel: Channel,
        *,
        tickers: Iterable[str] | None = None,
        contracts: Iterable[str] | None = None,
        products: Iterable[str] | None = None,
        metric: Metric | None = None,
        filter: dict[str, Any] | None = None,
        delivery: Delivery = "events",
        queue_size: int = 256,
        max_bytes: int = 16 * 1024 * 1024,
        max_lag: float = 60,
    ) -> SyncSubscription:
        sub = self._core.subscribe(
            channel,
            tickers=tickers,
            contracts=contracts,
            products=products,
            metric=metric,
            filter=filter,
            delivery=delivery,
            queue_size=queue_size,
            max_bytes=max_bytes,
            max_lag=max_lag,
        )
        return SyncSubscription(self, sub)

    def latest(
        self,
        channel: Channel,
        *,
        ticker: str | None = None,
        contract: str | None = None,
        product: str | None = None,
        metric: Metric | None = None,
        max_age: float | None = None,
        require_live: bool = False,
    ) -> Latest:
        return self._inspect(
            lambda: self._core.latest(
                channel,
                ticker=ticker,
                contract=contract,
                product=product,
                metric=metric,
                max_age=max_age,
                require_live=require_live,
            )
        )

    def flow_rows(self, where: Callable[[dict[str, Any]], bool] | None = None) -> list[dict[str, Any]]:
        rows = self._inspect(self._core.flow_rows)
        return rows if where is None else [row for row in rows if where(row)]

    def status(self) -> dict[str, Any]:
        return self._inspect(self._core.status)

    @contextmanager
    def serve_local(self, channel: Channel | Iterable[LocalScope], **options: Any) -> Iterator[LocalServer]:
        server = self._core.serve_local(channel, **options)
        self._run(server.__aenter__)
        try:
            yield server
        finally:
            if not self._closed:
                self._run(server.close)

    def close(self) -> None:
        async def finish() -> None:
            await self._core.close()
            await self._transport.close()

        with self._lock:
            if self._closed:
                return
            self._closed = True
            loop = self._loop
        if loop is not None:
            assert self._thread is not None
            try:
                asyncio.run_coroutine_threadsafe(finish(), loop).result()
            finally:
                loop.call_soon_threadsafe(loop.stop)
                self._thread.join()
                loop.close()


class SyncSubscription:
    def __init__(self, feed: SyncFeed, core: Subscription) -> None:
        self._feed, self._core = feed, core

    def __enter__(self) -> SyncSubscription:
        self._feed._run(self._core.__aenter__)
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __iter__(self) -> Iterator[Event]:
        return self

    def __next__(self) -> Event:
        try:
            return self._feed._run(self._core.__anext__)
        except StopAsyncIteration:
            raise StopIteration from None
        except NightwatchError:
            if self._feed._closed:
                raise StopIteration from None
            raise

    def status(self) -> ReaderStatus:
        return self._feed._inspect(self._core.status)

    def replace_filter(self, conditions: dict[str, Any]) -> None:
        self._feed._run(lambda: self._core.replace_filter(conditions))

    def close(self) -> None:
        if not self._feed._closed:
            self._feed._run(self._core.close)
