"""Errors raised by this package. Catch NightwatchError to handle all of them."""

from __future__ import annotations

from typing import Any


class NightwatchError(Exception):
    """Base class for every error this package raises on purpose."""


class ConnectionFailed(NightwatchError):
    """The API could not be reached after the allowed retries."""


class ApiError(NightwatchError):
    """The API answered, but not with data.

    ``code`` is the stable identifier to branch on. ``message`` and ``hint`` are
    for people and may be reworded by the server at any time.
    """

    def __init__(self, status: int, payload: Any = None, retry_after: float | None = None) -> None:
        payload = payload if isinstance(payload, dict) else {}
        error = payload.get("error")
        error = error if isinstance(error, dict) else {}
        meta = payload.get("_meta")
        meta = meta if isinstance(meta, dict) else {}
        self.status = status
        self.payload = payload
        self.code: str = error.get("code") or ("MATERIALIZING" if status == 202 else f"HTTP_{status}")
        self.message: str = error.get("message") or (
            "The data is still being prepared" if status == 202 else "The API returned no error details"
        )
        self.hint: str | None = error.get("hint") or meta.get("hint")
        self.docs_url: str | None = error.get("docs_url")
        self.request_id: str | None = error.get("request_id") or meta.get("request_id")
        self.recoverable: bool | None = error.get("recoverable")
        self.retry_after = retry_after
        super().__init__(status, payload)

    def __str__(self) -> str:
        parts = [f"{self.code} (HTTP {self.status}): {self.message}"]
        if self.hint:
            parts.append(f"Hint: {self.hint}")
        if self.docs_url:
            parts.append(f"Docs: {self.docs_url}")
        if self.request_id:
            parts.append(f"request_id: {self.request_id}")
        return " | ".join(parts)


class StreamError(NightwatchError):
    """A stream ended and reconnecting would not help.

    ``code`` is the WebSocket close code, the HTTP status of a refused
    handshake, or a short word such as ``"too_slow"`` when the SDK stopped it.
    """

    def __init__(self, code: Any, reason: str) -> None:
        self.code = code
        self.reason = reason
        super().__init__(code, reason)

    def __str__(self) -> str:
        return f"Stream stopped ({self.code}): {self.reason}"


class NoMatch(NightwatchError):
    """No exact operation. Ask for search candidates separately."""
