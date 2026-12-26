"""Opt-in, fixed-scope sharing on 127.0.0.1. No REST forwarding or remote credentials."""

from __future__ import annotations

import asyncio
import json
import secrets
from collections.abc import Iterable
from dataclasses import asdict
from http import HTTPStatus
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from .errors import StreamError
from .events import Channel, LocalScope

if TYPE_CHECKING:
    from .feed import Feed


class _Scope:
    """A pinned selector set. Local peers can only join an already requested scope."""

    def __init__(self, feed: Feed, channel: Channel, **options: Any):
        self.feed, self.channel = feed, channel
        self.anchor = feed.subscribe(channel, **options)
        self.anchor._pin = True
        self.options = {
            key: value for key, value in options.items() if key in ("queue_size", "max_bytes", "max_lag", "delivery")
        }
        first = self.anchor.keys[0]
        self.label: dict[str, str] = {"channel": channel}
        if channel == "flow":
            self.options["filter"] = json.loads(self.anchor.scope)
        else:
            for key in self.anchor.keys:
                self.options.setdefault(key.field, []).append(key.symbol)
            if first.metric:
                self.options["metric"] = first.metric
                self.label["metric"] = first.metric

    def snapshot(self) -> dict[str, Any]:
        if self.anchor.status().closed:
            return {**self.label, "items": {}, "error": self.anchor.status().reason}
        states = self.feed._dispatch.states
        items = {k.symbol or "flow": asdict(states[k].latest()) for k in self.anchor.keys}
        return {**self.label, "items": items}

    async def forward(self, socket: ServerConnection) -> None:
        try:
            if self.anchor.status().closed:
                raise StreamError(self.anchor.status().reason, "Subscription ended")
            async with self.feed.subscribe(self.channel, **self.options) as reader:
                async for event in reader:
                    await asyncio.wait_for(socket.send(json.dumps(event, separators=(",", ":"))), 5)
        except StreamError as error:
            await asyncio.wait_for(socket.send(json.dumps({**self.label, "type": "error", "code": error.code})), 5)
            if error.code == "too_slow":
                raise


class LocalServer:
    def __init__(
        self,
        feed: Feed,
        channel: Channel | Iterable[LocalScope],
        port: int,
        origins: Iterable[str],
        options: dict[str, Any],
    ):
        self._feed = feed
        self._port = port
        if isinstance(origins, str):
            raise ValueError("Pass an explicit list of local browser origins")
        self._origins = set(origins)
        for origin in self._origins:
            parts = urlsplit(origin)
            if parts.scheme not in ("http", "https") or parts.hostname not in ("127.0.0.1", "localhost", "::1"):
                raise ValueError("Only exact local browser origins can be allowed")
            if parts.username or parts.password or parts.path or parts.query or parts.fragment:
                raise ValueError("Expected scheme and local host with an optional port")
        if isinstance(channel, str):
            self._scopes = [_Scope(feed, channel, **options)]
        else:
            if options:
                raise ValueError("Pass each selector and its delivery options together in the list")
            self._scopes = [_Scope(feed, **item) for item in channel]
            if not self._scopes:
                raise ValueError("Choose at least one local channel")
            if len({(s.channel, s.anchor.keys[0].metric) for s in self._scopes}) != len(self._scopes):
                raise ValueError("Group selectors for each channel and metric into one scope")
        self._server: Server | None = None
        self._host = ""
        self._token = secrets.token_urlsafe(32)

    @property
    def token(self) -> str:
        """Local capability only. Hand it to trusted local readers privately."""
        return self._token

    @property
    def http_url(self) -> str:
        return f"http://{self._host}/state"

    @property
    def ws_url(self) -> str:
        return f"ws://{self._host}/events"

    async def __aenter__(self) -> LocalServer:
        if self._server is not None or not self._token:
            raise RuntimeError("Create a new local server for each context")
        self._server = await serve(
            self._send,
            "127.0.0.1",
            self._port,
            process_request=self._check,
            max_size=1024,
            max_queue=2,
            open_timeout=5,
            close_timeout=1,
            server_header=None,
        )
        self._host = f"127.0.0.1:{next(iter(self._server.sockets)).getsockname()[1]}"
        try:
            for scope in self._scopes:
                await scope.anchor.__aenter__()
        except BaseException:
            await self.close()
            raise
        self._feed._servers.add(self)
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def _snapshot(self) -> dict[str, Any]:
        results = [s.snapshot() for s in self._scopes]
        return results[0] if len(results) == 1 else {"channels": results}

    def _authorized(self, token: str) -> bool:
        return bool(self._token) and secrets.compare_digest(token.encode(), self._token.encode())

    def _check(self, socket: ServerConnection, request: Request) -> Response | None:
        headers = request.headers
        origins = headers.get_all("Origin")
        if headers.get_all("Host") != [self._host] or (
            origins and (len(origins) != 1 or origins[0] not in self._origins)
        ):
            return socket.respond(HTTPStatus.FORBIDDEN, "Local readers only")
        if request.path == "/events":
            return None
        if request.path != "/state":
            return socket.respond(HTTPStatus.NOT_FOUND, "Unknown path")
        auth = headers.get_all("Authorization")
        if len(auth) != 1 or not auth[0].startswith("Bearer ") or not self._authorized(auth[0][7:]):
            return socket.respond(HTTPStatus.UNAUTHORIZED, "Local token required")
        ended = all(s.anchor.status().closed for s in self._scopes)
        status = HTTPStatus.SERVICE_UNAVAILABLE if ended else HTTPStatus.OK
        response = socket.respond(status, json.dumps(self._snapshot(), separators=(",", ":"), allow_nan=False))
        del response.headers["Content-Type"]
        response.headers["Content-Type"] = "application/json"
        response.headers["Cache-Control"] = "no-store"
        return response

    async def _send(self, socket: ServerConnection) -> None:
        try:
            # Browsers can set the first text frame. Never put a capability in the URL.
            token = await asyncio.wait_for(socket.recv(), 5)
            if not isinstance(token, str) or not self._authorized(token):
                await socket.close(4401, "Local token required")
                return
            await self._forward(socket)
        except ConnectionClosed:
            return
        except (StreamError, asyncio.TimeoutError):
            await socket.close(4008, "Local reader timed out or exceeded its queue limit")

    async def _forward(self, socket: ServerConnection) -> None:
        # One writer per scope sends complete messages. A denied channel doesn't cancel other streams.
        writers = {asyncio.create_task(s.forward(socket)) for s in self._scopes}
        closed = asyncio.create_task(socket.wait_closed())
        try:
            while writers:
                done, _ = await asyncio.wait(writers | {closed}, return_when=asyncio.FIRST_COMPLETED)
                if closed in done:
                    return
                for job in done:
                    await job
                    writers.discard(job)
            await socket.close(1013, "All subscriptions ended")
        finally:
            for job in writers | {closed}:
                job.cancel()
            await asyncio.gather(closed, *writers, return_exceptions=True)

    async def close(self) -> None:
        self._feed._servers.discard(self)
        self._token = ""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for scope in self._scopes:
            await scope.anchor.close()
