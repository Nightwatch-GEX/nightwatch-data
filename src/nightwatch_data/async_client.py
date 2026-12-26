"""The asynchronous client. Keep one instance for the lifetime of the event loop."""

from __future__ import annotations

import warnings
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

from .async_transport import AsyncTransport
from .budget import Budget
from .catalog import Catalog
from .client import _check_result, _credentials, _inspect_result, _next_cursor, _path, _query
from .errors import ApiError
from .events import Channel
from .operations import Bound, refreshed
from .resources import AsyncNamed
from .transport import BASE_URL

if TYPE_CHECKING:
    from .agent import AsyncAgent
    from .feed import Feed
    from .reader import Subscription


class AsyncClient(AsyncNamed):
    """Native asyncio HTTP and streaming, scoped to one environment, identity and event loop."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = BASE_URL,
        timeout: float = 30,
        max_wait: float = 90,
        retries: int = 3,
        concurrency: int = 5,
        rpm: int = 60,
        max_queue: int = 128,
        deadline: float | None = None,
        max_units: int | None = None,
        max_requests: int | None = None,
    ) -> None:
        self._extra: dict[str, Any] = {}
        self._catalog = Catalog(base_url=base_url)
        self.budget = Budget(max_units, max_requests)
        self._transport = AsyncTransport(
            _credentials(api_key),
            base_url,
            timeout,
            max_wait,
            retries,
            self.budget,
            concurrency,
            rpm,
            max_queue,
            deadline,
        )
        self._feed: Feed | None = None

    async def __aenter__(self) -> AsyncClient:
        self._transport.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        try:
            if self._feed is not None:
                await self._feed.close()
        finally:
            await self._transport.close()

    @property
    def feed(self) -> Feed:
        from .feed import Feed

        if self._feed is None:
            self._feed = Feed(self._transport)
        return self._feed

    def stream(self, channel: Channel, /, **conditions: Any) -> Subscription:
        return self.feed.subscribe(channel, **conditions)

    def request_status(self) -> dict[str, int | float]:
        """Local HTTP concurrency, backlog, limits and server-directed cooldown."""
        return self._transport.scheduler.status()

    def agent(
        self, *, max_units: int = 10, max_requests: int = 4, max_pages: int = 1, timeout: float = 15, max_rows: int = 25
    ) -> AsyncAgent:
        from .agent import AsyncAgent

        return AsyncAgent(self, max_units, max_requests, max_pages, timeout, max_rows)

    async def _execute(self, bound: Bound, budget: Budget | None = None) -> Any:
        return await self._transport.send(
            bound.method,
            bound.path,
            dict(bound.query),
            json=dict(bound.body) or None,
            anonymous=bound.anonymous,
            budget=budget,
        )

    async def get(self, path: str, params: dict[str, Any] | None = None, /, **more: Any) -> Any:
        return await self._transport.send("GET", _path(path), _query(params, more))

    async def request(self, method: str, path: str, *, params: dict[str, Any] | None = None, json: Any = None) -> Any:
        return await self._transport.send(method, _path(path), _query(params, {}), json=json)

    async def pages(
        self, path: str, params: dict[str, Any] | None = None, /, *, max_pages: int = 10, **more: Any
    ) -> AsyncIterator[dict[str, Any]]:
        query = _query(params, more)
        for page in range(max_pages):
            reply = await self._transport.send("GET", _path(path), query, background=True)
            yield reply
            cursor = _next_cursor(reply)
            if not cursor:
                return
            if page + 1 == max_pages:
                warnings.warn(f"Stopped after max_pages={max_pages}, but {path} has more data", stacklevel=2)
            query = {**query, "cursor": cursor}

    async def all_pages(
        self, path: str, params: dict[str, Any] | None = None, /, *, max_pages: int = 10, **more: Any
    ) -> list[dict[str, Any]]:
        for attempt in range(3):
            pages = []
            try:
                async for page in self.pages(path, params, max_pages=max_pages, **more):
                    pages.append(page)
                return pages
            except ApiError as error:
                if error.status != 400 or error.recoverable is False or not pages or attempt == 2:
                    raise
        raise AssertionError("unreachable")

    async def check(self, *, compact: bool = False) -> dict[str, Any]:
        return _check_result(await self.get("/v1/discover"), compact)

    async def refresh_catalog(self) -> None:
        doc = await self._transport.send("GET", "/v1/openapi.json", anonymous=True)
        self._catalog.load(doc)
        self._extra = refreshed(doc)

    async def _catalog_ready(self) -> Catalog:
        if self._catalog._document is None:
            await self.refresh_catalog()
        return self._catalog

    async def find(self, words: str, limit: int = 8) -> list[dict[str, str]]:
        return (await self._catalog_ready()).find(words, limit)

    async def help(self, path: str) -> str:
        return (await self._catalog_ready()).help(path)

    async def inspect(self, path: str, *, account: bool = False) -> dict[str, Any]:
        result = (await self._catalog_ready()).inspect(path)
        return _inspect_result(result, await self.check() if account else None)
