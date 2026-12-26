"""Small, bounded tools for research. No prompt service, unrestricted paths or automatic guesses."""

from __future__ import annotations

import threading
from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from typing import Any

from .budget import Budget, BudgetExceeded, Usage
from .client import _check_result, _next_cursor
from .events import Channel
from .operations import Bound, bind, definitions
from .research import Plan, compact, prepare, search


class _Research:
    def __init__(
        self, client: Any, max_units: int, max_requests: int, max_pages: int, timeout: float, max_rows: int
    ) -> None:
        if any(type(x) is not int or x <= 0 for x in (max_pages, max_rows)):
            raise ValueError("max_pages and max_rows must be positive integers")
        if max_units is None or max_requests is None or timeout is None:
            raise ValueError("Explicit unit, request and time limits are required")
        self._client = client
        self._budget = Budget(max_units, max_requests, timeout=timeout, parent=client.budget)
        self._max_rows = max_rows
        self._max_pages = max_pages
        self._pages = 0
        # A synchronous agent can be called by several workers at once.
        self._lock = threading.Lock()
        self._owner = object()

    @property
    def usage(self) -> Usage:
        return self._budget.usage

    def _find(self, words: str, limit: int) -> list[dict[str, Any]]:
        return search(words, limit, self._budget.account)

    def _prepare(self, name: str, params: dict[str, Any], *, execute: bool = False) -> tuple[Plan, Bound | None]:
        plan, bound = prepare(name, params, self._budget, self._owner)
        if plan.allowed and any(p["name"] == "cursor" for p in definitions()[name]["parameters"]):
            with self._lock:
                if self._pages >= self._max_pages:
                    return replace(plan, allowed=False, reason="page_limit"), None
                if execute:
                    self._pages += 1
        return plan, bound

    def _resolve(self, target: Plan | str, params: dict[str, Any]) -> Bound:
        if isinstance(target, Plan):
            if target._owner is not self._owner or params:
                raise ValueError("Use this agent's plan without overrides")
            if not target.allowed:
                raise BudgetExceeded(target.reason or "not_allowed")
            name, params = target.operation, dict(target._arguments)
        else:
            name = target
        # Resolve again, including current access, budget and deadline. Never trust a caller-supplied path.
        plan, bound = self._prepare(name, params, execute=True)
        if not plan.allowed or bound is None:
            raise BudgetExceeded(plan.reason or "not_allowed")
        return bound

    def _local(self, channel: Channel, **selector: Any) -> dict[str, Any]:
        view = self._client.feed.latest(channel, **selector)
        selection = compact({"data": view.data}, self._max_rows)
        return {
            "source": "local",
            "usable": view.usable,
            "reason": view.reason,
            "data": selection["data"],
            "client_truncated": selection["client_truncated"],
            "source_at": view.source_at,
            "age_seconds": view.age_seconds,
            "gaps": view.gaps,
            "mode": view.mode,
            "complete": view.complete and not selection["client_truncated"],
        }


class Agent(_Research):
    def check(self) -> dict[str, Any]:
        return _check_result(self._client._execute(bind("meta.discover", {}), self._budget), True)["quota"]

    def find(self, words: str, limit: int = 5) -> list[dict[str, Any]]:
        return self._find(words, limit)

    def preview(self, operation: str, **params: Any) -> Plan:
        return self._prepare(operation, params)[0]

    def call(self, operation: Plan | str, **params: Any) -> dict[str, Any]:
        bound = self._resolve(operation, params)
        return compact(self._client._execute(bound, self._budget), self._max_rows)

    def pages(self, operation: str, **params: Any) -> Iterator[dict[str, Any]]:
        for _ in range(self._max_pages):
            reply = self.call(operation, **params)
            yield reply
            cursor = _next_cursor(reply)
            if not cursor or reply["client_truncated"] or self._pages >= self._max_pages:
                return
            params["cursor"] = cursor

    def latest(self, channel: Channel, **selector: Any) -> dict[str, Any]:
        return self._local(channel, **selector)


class AsyncAgent(_Research):
    async def check(self) -> dict[str, Any]:
        return _check_result(await self._client._execute(bind("meta.discover", {}), self._budget), True)["quota"]

    async def find(self, words: str, limit: int = 5) -> list[dict[str, Any]]:
        return self._find(words, limit)

    async def preview(self, operation: str, **params: Any) -> Plan:
        return self._prepare(operation, params)[0]

    async def call(self, operation: Plan | str, **params: Any) -> dict[str, Any]:
        bound = self._resolve(operation, params)
        return compact(await self._client._execute(bound, self._budget), self._max_rows)

    async def pages(self, operation: str, **params: Any) -> AsyncIterator[dict[str, Any]]:
        for _ in range(self._max_pages):
            reply = await self.call(operation, **params)
            yield reply
            cursor = _next_cursor(reply)
            if not cursor or reply["client_truncated"] or self._pages >= self._max_pages:
                return
            params["cursor"] = cursor

    def latest(self, channel: Channel, **selector: Any) -> dict[str, Any]:
        return self._local(channel, **selector)
