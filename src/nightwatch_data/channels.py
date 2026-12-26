"""One writer for subscription deltas, confirmations and scope changes on a socket."""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from typing import Any

from .dispatch import Dispatcher
from .errors import StreamError
from .freshness import State
from .reader import Subscription
from .selectors import FUTURES, Key, product_of

ASK_AGAIN_EVERY = 30.0


class Channels:
    def __init__(self, dispatch: Dispatcher):
        self.dispatch = dispatch
        self.items: dict[Key, State] = {}
        self.changed = asyncio.Event()
        self._sent: dict[Key, tuple[str, State]] = {}
        self._number = 0
        self._change: tuple[Subscription, str, asyncio.Future[None]] | None = None
        self._change_id: str | None = None

    def want(self, key: Key, state: State) -> None:
        self.items[key] = state
        self.changed.set()

    def remove(self, key: Key) -> None:
        self.items.pop(key, None)
        if key.channel == "flow":
            self._finish_change("closed")
        self.changed.set()

    def _id(self) -> str:
        self._number += 1
        return f"s{self._number}"

    def reset(self, reason: str) -> None:
        self._sent.clear()
        self._number = 0
        self._finish_change("interrupted")
        self.dispatch.interrupted(self.items, reason)

    def request_id(self, key: Key) -> str | None:
        return self._sent[key][0] if key in self._sent else None

    def change(self, reader: Subscription, scope: str) -> asyncio.Future[None]:
        if self._change is not None:
            raise ValueError("A Flow filter change is already pending")
        done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._change = reader, scope, done
        self.changed.set()
        return done

    @property
    def changing(self) -> bool:
        return self._change is not None

    def _finish_change(self, reason: str | None) -> None:
        if not self._change:
            return
        reader, scope, done = self._change
        self._change = self._change_id = None
        if reason is None:
            reader.scope = scope
            self.dispatch.book.clear()
            state = self.items[Key("flow")]
            state.clear("waiting")
            if not done.done():
                done.set_result(None)
        elif not done.done():
            done.set_exception(StreamError(reason, "Flow filter change was not confirmed"))

    def _batch(self, selectors: list[Key], kind: str) -> list[dict[str, Any]]:
        groups: dict[tuple[str, str, str, object], list[Key]] = defaultdict(list)
        for key in selectors:
            groups[key.channel, key.metric, key.field, key.batch].append(key)
        frames = []
        for (channel, metric, field, _), group in groups.items():
            size = 200 if channel == "option-quotes" else 20
            for offset in range(0, len(group), size):
                selected = group[offset : offset + size]
                request_id = self._id()
                frame: dict[str, Any] = {"type": kind, "channel": channel, "id": request_id}
                if channel == "flow":
                    if kind == "subscribe":
                        reader = next(iter(self.dispatch.readers[selected[0]]))
                        if reader.scope != "{}":
                            frame["filter"] = json.loads(reader.scope)
                elif selected[0].symbol:
                    frame[field] = [key.wire or key.symbol for key in selected]
                if selected[0].options != "{}":
                    frame.update(json.loads(selected[0].options))
                if metric:
                    frame["metric"] = metric
                for key in selected:
                    if kind == "subscribe":
                        state = self.items[key]
                        self._sent[key] = (request_id, state)
                        previous = state.reason if state.status == "deferred" else None
                        state.clear("pending", previous)
                    else:
                        self._sent.pop(key, None)
                frames.append(frame)
        return frames

    def changes(self) -> list[dict[str, Any]]:
        self.changed.clear()
        removed = [key for key, (_, before) in self._sent.items() if self.items.get(key) is not before]
        frames = self._batch(removed, "unsubscribe")
        additions = [
            key
            for key, state in self.items.items()
            if key not in self._sent and state.status != "rejected" and state.retry_at <= time.monotonic()
        ]
        frames.extend(self._batch(additions, "subscribe"))
        if self._change and self._change_id is None:
            self._change_id = self._id()
            scope = self._change[1]
            update: dict[str, Any] = {"type": "subscribe", "channel": "flow", "id": self._change_id}
            if scope != "{}":
                update["filter"] = json.loads(scope)
            frames.append(update)
        return frames

    def receive(self, frame: dict[str, Any], size: int) -> None:
        kind, request_id = frame["type"], frame.get("id")
        if kind in ("data", "pulse", "heatmap", "flow", "resync"):
            self.dispatch.data(self.items, frame, size)
            return
        if kind not in ("subscribed", "subscribe_rejected", "unsubscribed", "error"):
            # Extension frames have no schema. Forward only when one raw reader owns this address.
            readers = {r for k in self.items for r in self.dispatch.readers[k]}
            if len(readers) == 1:
                next(iter(readers))._extension(frame, size)
            return
        if self._change and request_id and request_id == self._change_id:
            if kind == "subscribed":
                self._finish_change(None)
                key = Key("flow")
                self._sent[key] = (request_id, self.items[key])
                self.dispatch.broadcast([key], frame)
            else:
                self._finish_change(frame.get("reason") or frame.get("code") or "refused")
            return
        if kind == "error" and request_id is None:
            raise StreamError(frame.get("code", "error"), "Unscoped stream error")
        affected = []
        selector = next((f for f in ("products", "contracts", "tickers") if f in frame), None)
        for key, (sent, state) in tuple(self._sent.items()):
            if request_id is not None and request_id != sent:
                continue
            if self.items.get(key) is not state or frame.get("channel", key.channel) != key.channel:
                continue
            if key.metric and frame.get("metric", key.metric) != key.metric:
                continue
            if selector and (key.field != selector or key.symbol not in frame[selector]):
                continue
            if kind == "subscribed":
                mode = frame.get("mode")
                mapping = None
                if key.channel in FUTURES:
                    product, contract = frame.get("product"), frame.get("contract_symbol")
                    if (
                        not selector
                        or not contract
                        or not product
                        or product_of(contract) != product
                        or key.symbol != (product if selector == "products" else contract)
                    ):
                        continue
                    mapping = product, contract
                if state.mode != mode or state.mapping != mapping or state.status != "active":
                    state.clear("waiting")
                state.mode, state.mapping = mode, mapping
            else:
                self._sent.pop(key)
                reason = frame.get("reason") or frame.get("code") or kind
                retry = reason in ("capacity", "unavailable")
                repeated = retry and state.status == "pending" and state.reason == reason
                if state.status in ("waiting", "active"):
                    state.gaps += 1
                    if key.channel == "flow":
                        self.dispatch.book.clear()
                state.clear("deferred" if retry else "rejected", reason)
                if retry:
                    state.retry_at = time.monotonic() + ASK_AGAIN_EVERY
                    if repeated:
                        continue
            affected.append(key)
        if affected:
            self.dispatch.broadcast(affected, {**frame, "channel": affected[0].channel})
            if kind != "subscribed":
                readers = {r for key in affected for r in self.dispatch.readers.get(key, ())}
                for reader in readers:
                    self.dispatch.end_if_rejected(reader)
