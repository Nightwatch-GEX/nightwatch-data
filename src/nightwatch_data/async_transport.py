"""Native asynchronous HTTP with per-client pooling, bounded work and cancellable shared reads."""

from __future__ import annotations

import asyncio
import math
from copy import deepcopy
from dataclasses import dataclass
from typing import Any

import httpx

from .budget import Budget, BudgetExceeded
from .connection import _certificates, _proxy
from .errors import ApiError, ConnectionFailed, NightwatchError
from .exchange import Request
from .scheduler import Scheduler
from .transport import _Remembered
from .version import USER_AGENT


@dataclass
class _Flight:
    task: asyncio.Task[Any]
    readers: int = 0
    shared: bool = False


class AsyncTransport:
    def __init__(
        self,
        key: str,
        base_url: str,
        timeout: float,
        max_wait: float,
        retries: int,
        budget: Budget,
        concurrency: int,
        rpm: int,
        max_queue: int,
        deadline: float | None,
    ):
        if not math.isfinite(max_wait) or max_wait < 0:
            raise ValueError("max_wait must be finite and nonnegative")
        if deadline is not None and (not math.isfinite(deadline) or deadline <= 0):
            raise ValueError("deadline must be positive and finite")
        self._key = key
        self._base = base_url.rstrip("/")
        self._timeout = timeout
        self._max_wait = max_wait
        self._retries = retries
        self._deadline = deadline
        self.budget = budget
        self.scheduler = Scheduler(concurrency, rpm, max_queue)
        self._http: httpx.AsyncClient | None = None
        self._cache = _Remembered()
        self._flights: dict[Any, _Flight] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        if self._closed:
            raise NightwatchError("The async client is closed")
        if self._loop is not None and self._loop is not loop:
            raise NightwatchError("Use one async client per event loop")
        if self._http is None:
            try:
                self._http = httpx.AsyncClient(
                    headers={"Accept": "application/json", "User-Agent": USER_AGENT},
                    timeout=self._timeout,
                    verify=_certificates(),
                    follow_redirects=False,
                    trust_env=False,
                    proxy=_proxy(self._base),
                )
            except ImportError as error:
                raise ConnectionFailed(
                    "SOCKS proxy support is missing. Configure HTTP(S) or install httpx[socks]."
                ) from error
            self._loop = loop

    async def send(
        self,
        method: str,
        path: str,
        params: dict[str, str] | None = None,
        json: Any = None,
        *,
        anonymous: bool = False,
        budget: Budget | None = None,
        background: bool = False,
        repeatable: bool | None = None,
    ) -> Any:
        self.start()
        request = Request(
            method,
            path,
            params,
            json,
            anonymous,
            repeatable,
            budget or self.budget,
            self._cache,
            self.scheduler.observe,
            self._retries,
            self._max_wait,
            self._deadline,
        )
        timed = request.time_left()
        if timed <= 0:
            raise BudgetExceeded("deadline")
        identity = (request.budget, request.key, request.repeat) if request.key else object()
        flight = self._flights.get(identity)
        if flight is None or flight.task.done():
            if len(self._flights) >= self.scheduler.max_queue + self.scheduler.concurrency:
                raise NightwatchError("Local request queue is full")
            task = asyncio.create_task(self._run(request, background))
            flight = self._flights[identity] = _Flight(task)
        else:
            flight.shared = True
        flight.readers += 1
        try:
            result = await asyncio.wait_for(asyncio.shield(flight.task), timed if math.isfinite(timed) else None)
            # Don't expose a cache object or mutable response shared by independent callers.
            return deepcopy(result) if flight.shared else result
        except asyncio.TimeoutError as error:
            raise BudgetExceeded("deadline") from error
        finally:
            flight.readers -= 1
            if not flight.readers:
                if self._flights.get(identity) is flight:
                    del self._flights[identity]
                if not flight.task.done():
                    flight.task.cancel()
                    await asyncio.gather(flight.task, return_exceptions=True)

    async def _run(self, request: Request, background: bool) -> Any:
        assert self._http is not None
        while True:
            async with self.scheduler.slot(request.path, background):
                try:
                    with request.attempt() as headers:
                        if not request.anonymous:
                            headers["Authorization"] = "Bearer " + self._key
                        response = await self._http.request(
                            request.method,
                            self._base + request.path,
                            params=request.params,
                            json=request.body,
                            headers=headers,
                        )
                        result = request.read(response)
                        if request.operation == "meta.discover" and isinstance(result, dict):
                            self.scheduler.configure((result.get("data") or {}).get("quota") or {})
                        return result
                except httpx.TransportError as error:
                    failure: ApiError | ConnectionFailed = request.disconnected(error)
                except ApiError as api_error:
                    failure = api_error
            await asyncio.sleep(request.pause(failure))

    async def close(self) -> None:
        self._closed = True
        tasks = [item.task for item in self._flights.values()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._http:
            await self._http.aclose()
