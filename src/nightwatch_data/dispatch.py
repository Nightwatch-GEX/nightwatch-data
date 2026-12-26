"""Route a decoded message once. Index readers by exact selector, never just by channel."""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any

from .errors import StreamError
from .freshness import FlowBook, State, utc
from .reader import Subscription
from .selectors import FUTURES, Key

_READY = {"waiting", "active"}


def size_of(frame: dict[str, Any]) -> int:
    return len(json.dumps(frame, separators=(",", ":")).encode())


class Dispatcher:
    def __init__(self) -> None:
        self.states: dict[Key, State] = {}
        self.readers: dict[Key, set[Subscription]] = {}
        self.book = FlowBook()

    def broadcast(self, keys: list[Key], frame: dict[str, Any], size: int | None = None) -> None:
        by_reader: dict[Subscription, list[Key]] = defaultdict(list)
        for key in keys:
            for reader in self.readers.get(key, ()):
                by_reader[reader].append(key)
        for reader, selected in by_reader.items():
            message = frame
            field = selected[0].field
            if reader.delivery == "latest":
                for key in selected:
                    if self.states[key].status != "active":
                        reader._discard(key)
            if selected[0].metric and "metric" not in message:
                message = {**message, "metric": selected[0].metric}
            if field in frame and len(selected) != len(frame[field]):
                message = {**message, field: [k.symbol for k in selected]}
            reader._push(message, size or size_of(message))

    def seed(self, reader: Subscription, state: State) -> None:
        """A new local reader joining an existing upstream subscription gets the current status."""
        key = state.key
        if state.status == "pending":
            return
        if state.status == "disconnected":
            gap = {
                "type": "gap",
                "channel": key.channel,
                "reason": state.reason,
                "disconnected_at": state.disconnected_at,
            }
            reader._push(gap, size_of(gap))
            return
        kind = "subscribed" if state.status in _READY else "subscribe_rejected"
        frame: dict[str, Any] = {"channel": key.channel, "type": kind}
        if key.symbol:
            frame[key.field] = [key.symbol]
        if state.mapping:
            frame["product"], frame["contract_symbol"] = state.mapping
        if state.reason:
            frame["reason"] = state.reason
        if state.mode:
            frame["mode"] = state.mode
        if key.metric:
            frame["metric"] = key.metric
        reader._push(frame, size_of(frame))
        if state.last_frame:
            reader._push(state.last_frame, size_of(state.last_frame), key)
        elif state.value and key.channel in ("index-price", "option-quotes"):
            sample = {"type": "data", "channel": key.channel, "rows": [state.value]}
            if state.mode:
                sample["mode"] = state.mode
            reader._push(sample, size_of(sample), key)

    def end_if_rejected(self, reader: Subscription) -> None:
        if not reader.status().closed and all(self.states[key].status == "rejected" for key in reader.keys):
            code = self.states[reader.keys[-1]].reason
            symbols = ", ".join(k.symbol or k.channel for k in reader.keys)
            reader._stop(StreamError(code, f"No active selectors remain ({symbols})"), drain=True)

    def interrupted(self, items: dict[Key, State], reason: str) -> None:
        groups: dict[tuple[str, str], list[Key]] = defaultdict(list)
        disconnected_at = utc()
        for key, state in items.items():
            if state.status == "rejected":
                continue
            if state.status in _READY:
                state.gaps += 1
                groups[key.channel, key.metric].append(key)
            state.clear("disconnected", reason)
            state.disconnected_at = disconnected_at
        for (channel, _), keys in groups.items():
            if channel == "flow":
                self.book.clear()
            self.broadcast(
                keys,
                {"type": "gap", "channel": channel, "disconnected_at": disconnected_at, "reason": reason},
            )

    def data(self, items: dict[Key, State], frame: dict[str, Any], size: int) -> None:
        kind, channel = frame["type"], frame["channel"]
        received = utc()
        if kind in ("pulse", "heatmap"):
            key = Key(channel, frame["ticker"], frame.get("metric", "gex") if channel == "heatmap" else "")
            entry = items.get(key)
            if not entry or entry.status not in _READY or frame["data"].get("ticker", key.symbol) != key.symbol:
                return
            if frame["data"].get("metric", key.metric) != key.metric:
                return
            entry.update(frame["data"], received, frame)
            for reader in tuple(self.readers[key]):
                reader._push(frame, size, key)
            return
        if channel == "flow":
            key = Key(channel)
            entry = items.get(key)
            if not entry or entry.status not in _READY:
                return
            if kind == "resync":
                self.book.clear()
                entry.clear("waiting", "resync")
                entry.gaps += 1
            elif kind == "flow" and frame["rows"]:
                self.book.update(frame["rows"])
                entry.update(frame["rows"][-1], received, frame)
            self.broadcast([key], frame, size)
            return
        if kind != "data":
            return

        # Keep wire order, including duplicate prints. Only latest readers merge by instrument.
        batches: dict[Subscription, list[dict[str, Any]]] = defaultdict(list)
        newest: dict[tuple[Subscription, Key], dict[str, Any]] = {}
        futures = channel in FUTURES
        field = "contract_symbol" if channel == "option-quotes" else "ticker"
        keys: tuple[Key, ...]
        for row in frame["rows"]:
            if futures:
                pair = row["product"], row["contract_symbol"]
                keys = (Key(channel, pair[1]), Key(channel, pair[0]))
                delivered: set[Subscription] = set()
            else:
                keys = (Key(channel, row[field]),)
            for key in keys:
                entry = items.get(key)
                if not entry or entry.status not in _READY:
                    continue
                if futures and entry.mapping != pair:
                    continue
                if channel == "option-quotes" and entry.mode != frame.get("mode"):
                    continue
                changed = entry.update(row, received, frame)
                for reader in self.readers[key]:
                    if futures:
                        if reader in delivered:
                            continue
                        delivered.add(reader)
                    if reader.delivery == "events":
                        batches[reader].append(row)
                    elif changed:
                        newest[reader, key] = row
        for reader, rows in batches.items():
            message = frame if len(rows) == len(frame["rows"]) else {**frame, "rows": rows}
            reader._push(message, size if message is frame else size_of(message))
        for (reader, key), row in newest.items():
            message = {**frame, "rows": [row]}
            reader._push(message, size_of(message), key)
