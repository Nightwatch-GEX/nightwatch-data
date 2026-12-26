"""A mutable selector group for the blocking iterator. All changes run on the feed loop."""

from __future__ import annotations

import json
import math
from typing import Any

from .connection import address
from .dispatch import size_of
from .errors import StreamError
from .feed import Feed
from .freshness import utc
from .reader import Subscription
from .selectors import CHANNELS, FUTURES, Key, flow_filter, identity, selectors


def _keys(channel: str, conditions: dict[str, Any]) -> tuple[Key, ...]:
    # The raw iterator preserves spelling and per-request options on replay. Match confirmations
    # on the server identity. In particular, lower-case tickers may be refused independently.
    if {"channel", "id", "type"} & conditions.keys():
        raise ValueError("Channel, id and type are managed by the feed")
    selection = {k: v for k, v in conditions.items() if k in {"products", "contracts", "tickers", "metric"}}
    if channel == "flow" or channel in FUTURES:
        extra = conditions.keys() - selection.keys()
        if extra and not (channel == "flow" and extra == {"filter"}):
            raise ValueError(f"Unsupported conditions for {channel}")
        return selectors(channel, **selection)
    field = Key(channel).field
    values = selection.pop(field, ())
    metric = selection.pop("metric", "gex" if channel == "heatmap" else "")
    if selection or isinstance(values, str) or (not values and channel in CHANNELS):
        raise ValueError(f"Expected a nonempty collection of {field}")
    extras = json.dumps({k: v for k, v in conditions.items() if k not in (field, "metric")}, sort_keys=True)
    group = object()
    keys = []
    for raw in values:
        if not isinstance(raw, str) or not raw:
            raise ValueError("Expected nonempty symbols")
        keys.append(Key(channel, identity(channel, raw), metric, raw, extras, group))
    return tuple(dict.fromkeys(keys)) or (Key(channel, options=extras),)


class Subscriptions(Subscription):
    def __init__(self, feed: Feed, max_lag: float, give_up_after: float | None) -> None:
        super().__init__(feed, (), "{}", "events", 256, 16 * 1024 * 1024, max_lag)
        if give_up_after is not None and (not math.isfinite(give_up_after) or give_up_after < 0):
            raise ValueError("Expected a nonnegative reconnect budget or None")
        self.give_up_after = give_up_after
        self._received: dict[str, str] = {}
        self._lost: dict[str, Any] | None = None

    async def _check_address(self, keys: tuple[Key, ...]) -> None:
        if len({k.channel for k in keys}) > 1:
            token = await self._feed._tokens.get(routing_only=True)
            address(token, [key.channel for key in keys])

    async def __aenter__(self) -> Subscriptions:
        await self._check_address(self.keys)
        await super().__aenter__()
        return self

    async def add(self, channel: str, conditions: dict[str, Any]) -> None:
        if self._closed:
            raise StreamError("closed", "This stream has ended")
        selected = _keys(channel, conditions)
        if channel == "flow":
            if self._wake is not None and Key("flow") in self.keys:
                await self.replace_filter(conditions.get("filter") or {})
                return
            self.scope = flow_filter(conditions.get("filter"))
        additions = tuple(k for k in selected if k not in self.keys)
        if not additions:
            return
        before = self.keys
        if self._wake is not None:
            await self._check_address(before + additions)
        self.keys = before + additions
        if self._wake is not None:
            try:
                self._feed._attach(self, additions)
            except ValueError:
                self.keys = before
                raise

    async def remove(self, channel: str, conditions: dict[str, Any]) -> None:
        selected = _keys(channel, conditions) if conditions else None
        removed = tuple(k for k in self.keys if k.channel == channel and (selected is None or k in selected))
        if not removed or self._closed:
            return
        self.keys = tuple(k for k in self.keys if k not in removed)
        if self._wake is not None:
            self._feed._detach(self, removed)
            # A peer can still own the upstream selector. This acknowledgement is explicitly local.
            reply = {**conditions, "type": "unsubscribed", "channel": channel, "local": True}
            self._push(reply, size_of(reply))
        if not self.keys:
            self._stop(drain=True)
        elif self._wake is not None:
            self._feed._dispatch.end_if_rejected(self)

    def _pending(self) -> list[dict[str, Any]]:
        result: dict[tuple[str, str | None], dict[str, Any]] = {}
        for key in self.keys:
            state = self._feed._dispatch.states[key]
            if state.status in ("waiting", "active", "rejected"):
                continue
            owner = self._feed._owners.get(key)
            request = owner.request_id(key) if owner else None
            item = result.setdefault((key.channel, request), {"channel": key.channel, "id": request})
            if key.symbol:
                item.setdefault(key.field, []).append(key.wire or key.symbol)
            if key.metric:
                item["metric"] = key.metric
        return list(result.values())

    def _extension(self, frame: dict[str, Any], size: int) -> None:
        self._push(frame, size)

    def _push(self, event: dict[str, Any], size: int, key: Key | None = None) -> None:
        kind = event["type"]
        if kind == "gap":
            if self._lost is None:
                self._lost = {
                    "type": "gap",
                    "reason": event["reason"],
                    "disconnected_at": event["disconnected_at"],
                    "last_data_received_at": self._received.copy(),
                }
            return
        if kind == "subscribed" and self._lost is not None:
            self._lost.update(reconnected_at=utc(), pending=self._pending())
            super()._push(self._lost, size_of(self._lost))
            self._lost = None
        if kind in ("data", "pulse", "heatmap", "flow"):
            self._received[event["channel"]] = utc()
        super()._push(event, size, key)
