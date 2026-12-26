"""Synchronous HTTP authentication, connection reuse, pacing, waiting and retries."""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import OrderedDict
from email.utils import parsedate_to_datetime
from typing import Any

import requests

from .budget import Budget, BudgetExceeded
from .errors import ApiError, ConnectionFailed, NightwatchError
from .exchange import Request
from .version import USER_AGENT

log = logging.getLogger("nightwatch_data")

BASE_URL = "https://api.yehangshe.com"
NOTICE_HEADER = "X-Nightwatch-Notice"
LONGEST_INTERVAL = 10.0
REMEMBERED_BYTES = 16 * 1024 * 1024


class _Bearer(requests.auth.AuthBase):
    """An explicit auth handler also keeps ~/.netrc out of public requests."""

    def __init__(self, api_key: str | None) -> None:
        self._api_key = api_key

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        if self._api_key:
            request.headers["Authorization"] = f"Bearer {self._api_key}"
        return request


class _Pace:
    """Slow down once the account has no request left, instead of being refused.

    The allowance refills continuously and X-RateLimit-Reset is when it is full
    again, so one request becomes available after a small part of that time.
    The count covers the whole account, including other programs.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next_at = 0.0
        self._interval = 0.0

    def wait(self, budget: float | None = None) -> float | None:
        with self._lock:
            now = time.monotonic()
            delay = self._next_at - now if self._interval else 0.0
            if budget is not None and delay > budget:
                return None
            # Threads that arrive together queue up one interval apart.
            self._next_at = max(self._next_at, now) + self._interval
        if delay > 0:
            time.sleep(delay)
        return max(delay, 0.0)

    def note(self, headers: Any, error: ApiError | None = None) -> None:
        try:
            left, limit = int(headers["X-RateLimit-Remaining"]), int(headers["X-RateLimit-Limit"])
            # Both times come from the server, so a wrong local clock does not matter.
            full_in = float(headers["X-RateLimit-Reset"]) - parsedate_to_datetime(headers["Date"]).timestamp()
            interval = full_in / (limit - left) if left == 0 else 0.0
        except (KeyError, TypeError, ValueError, ZeroDivisionError):
            return
        with self._lock:
            self._interval = interval if 0 < interval <= LONGEST_INTERVAL else 0.0
            if self._interval:
                self._next_at = max(self._next_at, time.monotonic() + self._interval)


class _Remembered:
    """Recent responses that carried an ETag, so unchanged data is not sent again."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._items: OrderedDict[Any, tuple[str, Any]] = OrderedDict()
        self._size = 0
        self._notices: set[str] = set()

    def notice(self, headers: Any) -> None:
        notice = headers.get(NOTICE_HEADER)
        if notice and notice not in self._notices:
            self._notices.add(notice)
            log.warning("Notice from Nightwatch: %s", notice[:500])

    def get(self, key: Any) -> tuple[str, Any] | None:
        with self._lock:
            return self._items.get(key)

    def put(self, key: Any, response: Any) -> None:
        etag = response.headers.get("ETag")
        size = len(response.content)
        if not etag or size > REMEMBERED_BYTES // 4:
            return
        with self._lock:
            replaced = self._items.pop(key, None)
            self._size += size - (len(replaced[1].content) if replaced else 0)
            self._items[key] = (etag, response)
            while self._size > REMEMBERED_BYTES:
                self._size -= len(self._items.popitem(last=False)[1][1].content)


class Transport:
    def __init__(
        self,
        api_key: str | None,
        base_url: str,
        timeout: float,
        max_wait: float,
        retries: int,
        budget: Budget | None = None,
    ) -> None:
        if not math.isfinite(max_wait) or max_wait < 0:
            raise ValueError("max_wait must be finite and nonnegative")
        self.budget = budget or Budget()
        self._auth = _Bearer(api_key)
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._max_wait = max_wait
        self._retries = retries
        self._pace = _Pace()
        self._remembered = _Remembered()
        self._local = threading.local()
        self._closed = False

    def _session(self) -> requests.Session:
        # One session per thread: requests does not promise that sharing one is safe.
        session = getattr(self._local, "session", None)
        if session is None:
            session = self._local.session = requests.Session()
            session.headers.update({"Accept": "application/json", "User-Agent": USER_AGENT})
        return session

    def send(
        self,
        method: str,
        path: str,
        params: dict[str, str] | None = None,
        json: Any = None,
        repeatable: bool | None = None,
        *,
        anonymous: bool = False,
        budget: Budget | None = None,
    ) -> Any:
        """Send one request and return the decoded JSON, or bytes for other content.

        Only repeatable requests are ever sent twice. GET is; anything else is
        not unless the caller says so, because it may have taken effect.
        """
        if self._closed:
            raise NightwatchError("The client is closed")
        request = Request(
            method,
            path,
            params,
            json,
            anonymous,
            repeatable,
            budget or self.budget,
            self._remembered,
            self._pace.note,
            self._retries,
            self._max_wait,
        )
        if self._pace.wait(request.time_left()) is None:
            raise BudgetExceeded("deadline")
        while True:
            try:
                with request.attempt() as headers:
                    response = self._session().request(
                        request.method,
                        self._base_url + path,
                        params=request.params,
                        json=request.body,
                        auth=_Bearer(None) if anonymous else self._auth,
                        headers=headers,
                        timeout=(min(10, request.time_left()), min(self._timeout, request.time_left())),
                        allow_redirects=False,
                    )
                    return request.read(response)
            except requests.exceptions.InvalidSchema as error:
                raise ConnectionFailed("Unsupported proxy. Configure HTTP(S) or install requests[socks].") from error
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as error:
                failure: ApiError | ConnectionFailed = request.disconnected(error)
            except ApiError as api_error:
                failure = api_error
            time.sleep(request.pause(failure))
            paced = self._pace.wait(min(request.wait_left, request.time_left()))
            if paced is None:
                raise failure
            request.wait_left -= paced

    def close(self) -> None:
        self._closed = True
        session = getattr(self._local, "session", None)
        if session is not None:
            session.close()
            self._local.session = None
