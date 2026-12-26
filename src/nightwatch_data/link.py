"""One cancellable native WebSocket per address. Delivery never awaits a consumer."""

from __future__ import annotations

import asyncio
import json
import random
import re
import time
from datetime import datetime, timezone
from typing import Any

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from .async_transport import AsyncTransport
from .channels import Channels
from .connection import CLOSE_CODES, PROTOCOL, Lost, _certificates, _proxy, address, explain_close, unpack
from .dispatch import Dispatcher
from .errors import NightwatchError, StreamError
from .freshness import utc
from .version import USER_AGENT

HEARTBEAT = 25.0
HEARTBEAT_GRACE = 10.0
LONGEST_PAUSE = 30.0
STABLE_AFTER = 60.0


class Tokens:
    def __init__(self, transport: AsyncTransport) -> None:
        self._transport = transport
        self._value: dict[str, Any] | None = None
        self._pending: asyncio.Task[Any] | None = None

    async def get(self, *, routing_only: bool = False) -> dict[str, Any]:
        if self._value is not None:
            # Token expiry applies to handshakes only. An existing socket needs no new token for a delta.
            if routing_only:
                return self._value
            expires = datetime.fromisoformat(self._value["expires_at"].replace("Z", "+00:00"))
            if (expires - datetime.now(timezone.utc)).total_seconds() > 60:
                return self._value
        if self._pending is None:
            self._pending = asyncio.create_task(self._transport.send("POST", "/v1/stream/token", repeatable=True))
        task = self._pending
        try:
            self._value = (await asyncio.shield(task))["data"]
            return self._value
        finally:
            if task.done() and self._pending is task:
                self._pending = None

    def invalidate(self, used: dict[str, Any]) -> None:
        if used is self._value:
            self._value = None

    async def close(self) -> None:
        if self._pending is not None:
            self._pending.cancel()
            await asyncio.gather(self._pending, return_exceptions=True)
        self._value = None


class Link(Channels):
    def __init__(self, dispatch: Dispatcher, url: str, tokens: Tokens):
        super().__init__(dispatch)
        self.url, self.tokens = url, tokens
        self.connected = False
        self.heartbeat: str | None = None
        self.accepted: float | None = None
        self._refreshed = False
        self.generation = 0
        self.task: asyncio.Task[None] | None = None

    async def run(self) -> None:
        failures = 0
        since = time.monotonic()
        while self.items:
            self.accepted = None
            credentials = await self.tokens.get()
            if not self.items:
                return
            if any(address(credentials, [key.channel]) != self.url for key in self.items):
                return  # The owner will resolve the changed routing table again.
            try:
                await self._session(credentials)
                return
            except Lost as loss:
                delay, reason = loss.retry_after, str(loss)
            except (OSError, WebSocketException, asyncio.TimeoutError) as exc:
                delay, reason = 0, type(exc).__name__
            now = time.monotonic()
            up = now - self.accepted if self.accepted is not None else 0
            if up >= STABLE_AFTER:
                failures, since = 0, now
            self.reset(reason)
            if not self.items:
                return
            backoff = min(LONGEST_PAUSE, 2.0 ** min(failures, 5)) * random.uniform(0.5, 1)
            pause = max(delay, backoff)
            # A short-lived reader must never stop other readers of the same connection.
            for reader in {r for k in self.items for r in self.dispatch.readers[k]}:
                limit = reader.give_up_after
                if limit is None:
                    continue
                if up >= min(limit, STABLE_AFTER):
                    reader.started_at = now
                if now - max(reader.started_at, since) + pause > limit:
                    reader._stop(StreamError("unreachable", f"Reconnect time exceeded ({reason})"), drain=True)
            failures += 1
            end = now + pause
            while self.items and time.monotonic() < end:
                self.changed.clear()
                try:
                    await asyncio.wait_for(self.changed.wait(), end - time.monotonic())
                except asyncio.TimeoutError:
                    break

    async def _session(self, credentials: dict[str, Any]) -> None:
        try:
            async with connect(
                self.url,
                subprotocols=[PROTOCOL, credentials["token"]],  # type: ignore[list-item]
                user_agent_header=USER_AGENT,
                proxy=_proxy(self.url),
                ping_interval=None,
                ssl=_certificates() if self.url.startswith("wss:") else None,
                max_size=16 * 1024 * 1024,
                open_timeout=15,
                close_timeout=2,
            ) as socket:
                self.connected = True
                self.generation += 1
                await self._pump(socket)
        except InvalidStatus as refused:
            status = refused.response.status_code
            if status == 429 or status >= 500:
                retry = refused.response.headers.get("Retry-After", "")
                if retry.isdigit():
                    raise Lost(f"HTTP {status}, retry after {retry}s", float(retry)) from refused
                raise Lost(f"HTTP {status}") from refused
            raise StreamError(status, "The server refused the connection") from refused
        except ConnectionClosed as closed:
            code, reason = explain_close(closed)
            delay = 0.0
            if code in (4001, 4003) and not self._refreshed:
                self.tokens.invalidate(credentials)
                self._refreshed = True
                cooldown = re.search(r"Retry in ([0-9]+)s", reason)
                if cooldown:
                    delay = float(cooldown[1])
            elif code == 1000 or 4000 <= code < 5000:
                raise StreamError(code, f"{reason or 'Closed by the server'}. See {CLOSE_CODES}") from closed
            raise Lost(f"{code} {reason}".strip(), delay) from closed
        finally:
            self.connected = False

    async def _pump(self, socket: ClientConnection) -> None:
        heartbeat = HEARTBEAT
        self.heartbeat = None
        received_at = time.monotonic()
        self.changed.set()
        incoming = asyncio.create_task(socket.recv())
        changed = asyncio.create_task(self.changed.wait())
        try:
            while True:
                if self.changed.is_set():
                    for frame in self.changes():
                        await socket.send(json.dumps(frame))
                if not self.items:
                    return
                timeout = received_at + 2 * heartbeat + HEARTBEAT_GRACE - time.monotonic()
                completed, _ = await asyncio.wait(
                    [incoming, changed], timeout=max(0, timeout), return_when=asyncio.FIRST_COMPLETED
                )
                if not completed:
                    raise Lost("heartbeat_timeout")
                if changed in completed:
                    changed = asyncio.create_task(self.changed.wait())
                if incoming not in completed:
                    continue
                raw = unpack(incoming.result())
                message = json.loads(raw)
                received_at = time.monotonic()
                if self.accepted is None:
                    self.accepted = received_at
                if message["type"] == "subscribed":
                    self._refreshed = False
                if message["type"] == "hello":
                    heartbeat = float(message.get("heartbeat_interval_seconds", heartbeat))
                elif message["type"] == "ping":
                    self.heartbeat = utc()
                    self.changed.set()
                    await socket.send('{"type":"pong"}')
                else:
                    self.receive(message, len(raw.encode()) if isinstance(raw, str) else len(raw))
                incoming = asyncio.create_task(socket.recv())
        finally:
            for job in (changed, incoming):
                job.cancel()
            await asyncio.gather(changed, incoming, return_exceptions=True)


def failure(exc: Exception) -> StreamError:
    if isinstance(exc, StreamError):
        return exc
    code = getattr(exc, "code", type(exc).__name__)
    detail = str(exc) if isinstance(exc, NightwatchError) else "Invalid stream response or connection error"
    error = StreamError(code, detail)
    if isinstance(exc, NightwatchError):
        error.__cause__ = exc
    return error
