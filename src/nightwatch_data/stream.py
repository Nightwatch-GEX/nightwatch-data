"""Blocking, multi-channel view of a client's shared feed."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, cast

from .errors import NightwatchError, StreamError
from .subscriptions import Subscriptions
from .sync_feed import SyncFeed, SyncSubscription


class Stream:
    """One iterator over several selections on the same server address.

    Readers share subscriptions but have independent queues, lag limits and lifetimes.
    A gap precedes the first confirmation after reconnect. No trades are replayed.
    Leaving the loop releases this reader, including any dynamically added channels.
    """

    def __init__(self, feed: SyncFeed, *, max_lag: float = 60, give_up_after: float | None = 900) -> None:
        self._feed = feed
        self._group = Subscriptions(feed._core, max_lag, give_up_after)
        self._reader = SyncSubscription(feed, self._group)

    def subscribe(self, channel: str, /, **conditions: Any) -> Stream:
        """Add selectors before or while reading. A Flow change requires a sole reader."""
        self._feed._run(lambda: self._group.add(channel, conditions))
        return self

    def unsubscribe(self, channel: str, /, **conditions: Any) -> Stream:
        """Release only this reader's selection. Other readers remain subscribed."""
        self._feed._run(lambda: self._group.remove(channel, conditions))
        return self

    def __enter__(self) -> Stream:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __iter__(self) -> Iterator[dict[str, Any]]:
        try:
            for event in self._reader:
                yield cast(dict[str, Any], event)
        except StreamError as error:
            if isinstance(error.__cause__, NightwatchError):
                raise error.__cause__ from None
            raise
        finally:
            self.close()

    def close(self) -> None:
        self._reader.close()
