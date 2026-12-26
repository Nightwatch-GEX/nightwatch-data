"""One shared feed per client. All mutations run on the owning asyncio event loop."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from .async_transport import AsyncTransport
from .connection import address
from .dispatch import Dispatcher
from .errors import NightwatchError
from .events import Channel, Delivery, Latest, LocalScope, Metric
from .freshness import State
from .link import Link, Tokens, failure
from .reader import Subscription
from .selectors import Key, flow_filter, selectors

if TYPE_CHECKING:
    from .local import LocalServer


class Feed:
    def __init__(self, transport: AsyncTransport) -> None:
        self._transport = transport
        self._tokens = Tokens(transport)
        self._dispatch = Dispatcher()
        self._links: dict[str, Link] = {}
        self._owners: dict[Key, Link] = {}
        self._routing: asyncio.Task[None] | None = None
        self._closed = False
        self._servers: set[LocalServer] = set()
        self.give_up_after = 900.0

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
    ) -> Subscription:
        if filter is not None and channel != "flow":
            raise ValueError("Only Flow accepts filter")
        keys = selectors(channel, tickers, contracts, metric, products)
        return Subscription(self, keys, flow_filter(filter), delivery, queue_size, max_bytes, max_lag)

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
        if product is not None and contract is not None:
            raise ValueError("Look up one product or one contract at a time")
        (key,) = selectors(
            channel,
            [ticker] if ticker is not None else None,
            [contract] if contract is not None else None,
            metric,
            [product] if product is not None else None,
        )
        state = self._dispatch.states.get(key)
        if state is None:
            return Latest(False, "closed" if self._closed else "not_subscribed")
        return state.latest(max_age, require_live)

    def flow_rows(self, where: Callable[[dict[str, Any]], bool] | None = None) -> list[dict[str, Any]]:
        return self._dispatch.book.rows(where)

    def status(self) -> dict[str, Any]:
        items = []
        for key, state in self._dispatch.states.items():
            link = self._owners.get(key)
            items.append(
                {
                    "channel": key.channel,
                    "symbol": key.symbol,
                    "metric": key.metric,
                    **({"product": state.mapping[0], "contract_symbol": state.mapping[1]} if state.mapping else {}),
                    "readers": len(self._dispatch.readers[key]),
                    "status": state.status,
                    "mode": state.mode,
                    "reason": state.reason,
                    "gaps": state.gaps,
                    "source_at": state.source,
                    "received_at": state.received,
                    "connected": bool(link and link.connected),
                    "last_heartbeat": link.heartbeat if link else None,
                    "generation": link.generation if link else 0,
                }
            )
        return {
            "subscriptions": items,
            "flow_evicted": self._dispatch.book.evicted,
            "flow_unkeyed": self._dispatch.book.unkeyed,
            "connections": sum(link.connected for link in self._links.values()),
            "closed": self._closed,
        }

    def serve_local(
        self, channel: Channel | Iterable[LocalScope], *, port: int = 0, origins: Iterable[str] = (), **options: Any
    ) -> LocalServer:
        """Publish one channel or a fixed list of scopes through a single local port."""
        from .local import LocalServer

        return LocalServer(self, channel, port, origins, options)

    def _attach(self, reader: Subscription, added: tuple[Key, ...] | None = None) -> None:
        if self._closed:
            raise NightwatchError("Feed is closed")
        self._transport.start()
        dispatch = self._dispatch
        keys = added if added is not None else reader.keys
        for key in keys:
            current = dispatch.states.get(key)
            if current and current.key.options != key.options:
                raise ValueError("Shared selectors must use identical options")
        key = Key("flow")
        if key in keys and key in dispatch.readers:
            link = self._owners.get(key)
            if (link and link.changing) or next(iter(dispatch.readers[key])).scope != reader.scope:
                raise ValueError("Flow has a shared filter. Use the same filter or explicitly replace it.")
        for key in keys:
            existing = dispatch.states.get(key)
            if existing is None:
                dispatch.states[key] = State(key)
                dispatch.readers[key] = set()
            dispatch.readers[key].add(reader)
        for key in keys:
            if not reader.status().closed:
                dispatch.seed(reader, dispatch.states[key])
        dispatch.end_if_rejected(reader)
        self._schedule()

    def _detach(self, reader: Subscription, removed: tuple[Key, ...] | None = None) -> None:
        dispatch = self._dispatch
        for key in removed if removed is not None else reader.keys:
            members = dispatch.readers.get(key)
            if not members or reader not in members:
                continue
            members.remove(reader)
            if not members:
                del dispatch.readers[key]
                del dispatch.states[key]
                owner = self._owners.pop(key, None)
                if owner:
                    owner.remove(key)
                if key.channel == "flow":
                    dispatch.book.clear()

    def _schedule(self) -> None:
        if self._closed or self._routing is not None or not (self._dispatch.states.keys() - self._owners.keys()):
            return
        self._routing = asyncio.create_task(self._route())

    async def _route(self) -> None:
        try:
            if not self._dispatch.states:
                return
            credentials = await self._tokens.get(routing_only=True)
            for key, state in tuple(self._dispatch.states.items()):
                if key in self._owners:
                    continue
                url = address(credentials, [key.channel])
                link = self._links.get(url)
                if link is None:
                    link = self._links[url] = Link(self._dispatch, url, self._tokens)
                    link.task = asyncio.create_task(self._run(link))
                self._owners[key] = link
                link.want(key, state)
        except Exception as exc:
            self._failed(self._dispatch.states.keys() - self._owners.keys(), exc)
        finally:
            self._routing = None

    def _failed(self, keys: Iterable[Key], error: Exception) -> None:
        readers = {reader for key in keys for reader in self._dispatch.readers.get(key, ())}
        for reader in readers:
            reader._stop(failure(error), drain=True)

    async def _run(self, link: Link) -> None:
        try:
            await link.run()
        except Exception as exc:
            self._failed(link.items, exc)
        finally:
            self._links.pop(link.url, None)
            for key in link.items:
                self._owners.pop(key, None)
            self._schedule()

    async def _replace(self, reader: Subscription, conditions: dict[str, Any]) -> None:
        key = Key("flow")
        if self._dispatch.readers.get(key) != {reader}:
            raise ValueError("Only a sole active Flow reader can replace its filter")
        scope = flow_filter(conditions)
        if reader.scope == scope:
            return
        if self._dispatch.states[key].status not in ("waiting", "active"):
            raise ValueError("Wait for a Flow confirmation first")
        await self._owners[key].change(reader, scope)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for server in list(self._servers):
            await server.close()
        for members in tuple(self._dispatch.readers.values()):
            for reader in tuple(members):
                reader._stop()
        jobs = [link.task for link in self._links.values() if link.task]
        if self._routing:
            jobs.append(self._routing)
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await self._tokens.close()
