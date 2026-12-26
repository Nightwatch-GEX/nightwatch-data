"""Keep the original JSON envelope separate from the latest HTTP validation."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, TypedDict

from .errors import ApiError, NightwatchError


class Meta(TypedDict, total=False):
    request_id: str | None
    cache_hit: bool
    data_freshness_seconds: int | None
    rate_limit_remaining: int
    quota_remaining_pct: float
    truncated: bool
    notice: str
    next_cursor: str | None
    resume_cursor: str | None


@dataclass(frozen=True)
class Observation:
    status: int
    request_id: str | None
    validated_at: str
    rate_remaining: int | None
    quota_remaining: int | None
    _body_time: float
    _age: float | None

    @property
    def age_seconds(self) -> float | None:
        if self._age is None:
            return None
        return self._age + max(0.0, time.monotonic() - self._body_time)


class Reply(dict[str, Any]):
    """A regular JSON object with out-of-band HTTP information."""

    observation: Observation


def observed(reply: Any) -> Observation | None:
    return getattr(reply, "observation", None)


def decode_response(response: Any, original: Any = None) -> Any:
    body = response if original is None else original
    if "json" not in body.headers.get("Content-Type", ""):
        return body.content
    try:
        data = body.json()
    except ValueError as error:
        raise NightwatchError("The API returned invalid JSON") from error
    if not isinstance(data, dict):
        return data
    if original is None:
        body._nightwatch_time = time.monotonic()
    result = Reply(data)
    meta = result.get("_meta") or {}
    age = meta.get("data_freshness_seconds") if isinstance(meta, dict) else None
    request_id = response.headers.get("X-Request-Id")
    if original is None and not request_id and isinstance(meta, dict):
        request_id = meta.get("request_id")

    def number(header: str) -> int | None:
        value = response.headers.get(header, "")
        return int(value) if value.isdecimal() else None

    result.observation = Observation(
        response.status_code,
        request_id,
        datetime.now(timezone.utc).isoformat(),
        number("X-RateLimit-Remaining"),
        number("X-Quota-Remaining"),
        body._nightwatch_time,
        float(age) if isinstance(age, (int, float)) and age >= 0 else None,
    )
    return result


def to_error(response: Any) -> ApiError:
    try:
        payload = response.json()
    except ValueError:
        payload = None
    delay = None
    if isinstance(payload, dict):
        for part in (payload.get("error"), payload.get("_meta")):
            if isinstance(part, dict) and isinstance(part.get("retry_after_seconds"), (int, float)):
                delay = float(part["retry_after_seconds"])
                break
    if delay is None and response.headers.get("Retry-After", "").isdigit():
        delay = float(response.headers["Retry-After"])
    error = ApiError(response.status_code, payload, delay)
    error.request_id = error.request_id or response.headers.get("X-Request-Id")
    return error
