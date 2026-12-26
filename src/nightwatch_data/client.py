"""The synchronous client for named and raw queries, paging and streams."""

from __future__ import annotations

import os
import threading
import warnings
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any

from .budget import Budget
from .catalog import Catalog
from .errors import ApiError, NightwatchError
from .operations import Bound, refreshed, text
from .resources import Named
from .stream import Stream
from .transport import BASE_URL, Transport
from .version import __version__

if TYPE_CHECKING:
    from .agent import Agent
    from .sync_feed import SyncFeed

KEY_VARIABLES = ("GEX_API_KEY", "NIGHTWATCH_API_KEY")


def _credentials(api_key: str | None) -> str:
    key = (api_key or next(filter(None, map(os.environ.get, KEY_VARIABLES)), "")).strip()
    if not key:
        raise NightwatchError(
            f"No API key. Set the {KEY_VARIABLES[0]} environment variable. "
            "Keys are created at https://yehangshe.com/app/account/api"
        )
    if not key.isascii() or not key.isprintable():
        raise NightwatchError(f"Invalid API key format. Check {KEY_VARIABLES[0]} locally")
    return key


class Client(Named):
    """Access to the Nightwatch Data API.

    The key is read from the GEX_API_KEY environment variable unless given
    (NIGHTWATCH_API_KEY works too).
    ``max_wait`` bounds the sum of retry sleeps for one call, including jitter.
    ``retries`` bounds repeats after a dropped connection or a server error.
    Network timeouts and pacing before the first attempt are separate.
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = BASE_URL,
        timeout: float = 30,
        max_wait: float = 90,
        retries: int = 3,
        max_units: int | None = None,
        max_requests: int | None = None,
    ) -> None:
        key = _credentials(api_key)
        self._extra: dict[str, Any] = {}
        self._feed: SyncFeed | None = None
        self._feed_lock = threading.Lock()
        self._closed = False
        self._settings = (key, base_url, timeout, max_wait, retries)
        self.budget = Budget(max_units, max_requests)
        self._transport = Transport(key, base_url, timeout, max_wait, retries, self.budget)
        self._catalog = Catalog(self._transport)

    def __repr__(self) -> str:
        return "<nightwatch_data.Client>"

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        with self._feed_lock:
            self._closed = True
        try:
            if self._feed is not None:
                self._feed.close()
        finally:
            self._transport.close()

    @property
    def feed(self) -> SyncFeed:
        """Shared subscriptions and local cache, also used by stream()."""
        from .sync_feed import SyncFeed

        with self._feed_lock:
            if self._feed is None:
                if self._closed:
                    raise NightwatchError("The client is closed")
                self._feed = SyncFeed(*self._settings, self.budget)
            return self._feed

    def agent(
        self, *, max_units: int = 10, max_requests: int = 4, max_pages: int = 1, timeout: float = 15, max_rows: int = 25
    ) -> Agent:
        from .agent import Agent

        return Agent(self, max_units, max_requests, max_pages, timeout, max_rows)

    def _execute(self, bound: Bound, budget: Budget | None = None) -> Any:
        return self._transport.send(
            bound.method,
            bound.path,
            dict(bound.query),
            json=dict(bound.body) or None,
            anonymous=bound.anonymous,
            budget=budget,
        )

    def get(self, path: str, params: dict[str, Any] | None = None, /, **more: Any) -> Any:
        """GET any endpoint and return the response as the server sent it.

        JSON responses are a dict with ``data`` and ``_meta``. Query parameters
        may be keywords, a positional dict or ``params={...}``. Write ``from_``
        for ``from``. Lists are joined with commas.
        """
        return self._transport.send("GET", _path(path), _query(params, more))

    def request(self, method: str, path: str, *, params: dict[str, Any] | None = None, json: Any = None) -> Any:
        """Send any method. Only GET is ever retried."""
        return self._transport.send(method, _path(path), _query(params, {}), json=json)

    def pages(
        self, path: str, params: dict[str, Any] | None = None, /, *, max_pages: int = 10, **more: Any
    ) -> Iterator[dict[str, Any]]:
        """Yield complete responses up to max_pages. Each page can incur a charge.

        If the server rejects a cursor, the data changed while paging and the
        pages already yielded no longer fit together. Use ``all_pages`` when
        they must. A source truncation flag may remain even on the last page.
        """
        path, query = _path(path), _query(params, more)
        for number in range(1, max_pages + 1):
            page = self._transport.send("GET", path, query)
            yield page
            cursor = _next_cursor(page)
            if not cursor:
                return
            if number < max_pages:
                query = {**query, "cursor": cursor}
        warnings.warn(f"Stopped after max_pages={max_pages}, but {path} has more data", stacklevel=2)

    def all_pages(
        self, path: str, params: dict[str, Any] | None = None, /, *, max_pages: int = 10, **more: Any
    ) -> list[dict[str, Any]]:
        """Restart after a rejected cursor. This cannot freeze a live dataset."""
        for attempt in range(3):
            pages: list[dict[str, Any]] = []
            try:
                for page in self.pages(path, params, max_pages=max_pages, **more):
                    pages.append(page)
                return pages
            except ApiError as error:
                # A later 400 can indicate an expired cursor. Honor a definitive
                # refusal before re-reading potentially billable pages.
                if error.status != 400 or error.recoverable is False or not pages or attempt == 2:
                    raise
        raise AssertionError("unreachable")

    def stream(
        self, channel: str, /, *, max_lag: float = 60, give_up_after: float | None = 900, **conditions: Any
    ) -> Stream:
        """Subscribe to a WebSocket channel. Iterate over the result to receive messages.

        The blocking iterator shares its connection with client.feed. Use
        stream.subscribe() to add channels on that address while reading.
        """
        stream = Stream(self.feed, max_lag=max_lag, give_up_after=give_up_after)
        return stream.subscribe(channel, **conditions)

    def find(self, words: str, limit: int = 8) -> list[dict[str, str]]:
        """Search the live API description, for example ``find("iv rank")``."""
        return self._catalog.find(words, limit)

    def help(self, path: str) -> str:
        """Describe one endpoint and its parameters from the live API description."""
        return self._catalog.help(path)

    def refresh_catalog(self) -> None:
        """Fetch the latest public description after the server adds endpoints."""
        self._catalog.refresh()
        self._extra = refreshed(self._catalog._document or {"paths": {}})

    def inspect(self, path: str, *, account: bool = False) -> dict[str, Any]:
        """Describe one exact operation. Optionally add only its access and quota."""
        result = self._catalog.inspect(path)
        return _inspect_result(result, self.check() if account else None)

    def check(self, *, compact: bool = False) -> dict[str, Any]:
        """Check the key for free. Use compact=True to omit personal and per-command details."""
        return _check_result(self.get("/v1/discover"), compact)


def _inspect_result(result: dict[str, Any], check: dict[str, Any] | None) -> dict[str, Any]:
    if check:
        access = {"available": None, "quota": _quota(check)}
        for item in check.get("capabilities_detail") or []:
            if item.get("command") == result["operationId"]:
                access.update({key: item[key] for key in ("available", "tier", "tool", "coverage") if key in item})
                break
        result["account"] = access
    return result


def _check_result(result: Any, compact: bool) -> dict[str, Any]:
    if not isinstance(result, dict) or not isinstance(result.get("data"), dict):
        raise NightwatchError("No account data in the discovery response")
    data = result["data"]
    return {"sdk_version": __version__, **({"quota": _quota(data)} if compact else data)}


def _quota(data: dict[str, Any]) -> dict[str, Any]:
    quota = data.get("quota") or {}
    return {key: quota[key] for key in ("monthly_limit", "monthly_remaining", "monthly_reset_at") if key in quota}


def _next_cursor(page: Any) -> str | None:
    """An explicit null ends pagination. A resume_cursor serves a different purpose."""
    if not isinstance(page, dict):
        return None
    meta = page.get("_meta") or {}
    if "next_cursor" in meta:
        return meta["next_cursor"]
    data = page.get("data")
    if isinstance(data, dict) and isinstance(data.get("rows"), list):
        return data.get("next_cursor")
    return None


def _path(path: str) -> str:
    if not path.startswith("/"):
        raise ValueError(f"Pass a path such as /v1/discover, not {path!r}")
    if "{" in path:
        raise ValueError(f"Replace the placeholder in {path!r}, for example with a ticker")
    return path


def _query(params: dict[str, Any] | None, more: dict[str, Any]) -> dict[str, str]:
    # A scalar query called "params" still goes on the wire. The mapping form
    # works in get/pages/all_pages, including when forwarded by all_pages.
    if isinstance(more.get("params"), Mapping):
        if params is not None:
            raise TypeError("Pass the query mapping once, either positionally or as params=")
        params = more.pop("params")
    merged = dict(params or {})
    merged.update({name.removesuffix("_"): value for name, value in more.items()})
    return {name: text(value) for name, value in merged.items() if value is not None}
