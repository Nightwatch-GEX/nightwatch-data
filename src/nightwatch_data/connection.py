"""Wire format, endpoint routing and proxy selection."""

from __future__ import annotations

import gzip
import os
import ssl
from typing import Any

import certifi
from requests.utils import get_environ_proxies, select_proxy
from websockets.exceptions import ConnectionClosed

PROTOCOL = "dataplus-v1"
CLOSE_CODES = "https://docs.yehangshe.com/api/streaming/overview#close-codes"


class Lost(Exception):
    """The connection failed in a way that trying again can fix."""

    def __init__(self, reason: str, retry_after: float = 0) -> None:
        super().__init__(reason)
        self.retry_after = retry_after


def unpack(raw: str | bytes) -> str | bytes:
    if isinstance(raw, bytes) and raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return raw


def address(credentials: dict[str, Any], channels: list[str]) -> str:
    # ``channels`` lets the server add or move an address without a new SDK version.
    table = credentials.get("channels") or {"flow": credentials.get("flow_url")}
    addresses = {table.get(channel) or credentials["url"] for channel in channels}
    if len(addresses) != 1:
        raise ValueError("These channels use different connections. Open one stream for each")
    return addresses.pop()


def explain_close(closed: ConnectionClosed) -> tuple[int, str]:
    if closed.rcvd is None:
        return 1006, "connection cut"
    return closed.rcvd.code, closed.rcvd.reason


def _proxy(url: str) -> str | None:
    # Left alone, websockets prefers a SOCKS proxy, which needs another package,
    # while requests uses the HTTPS one. Follow requests so both take one route.
    address = url.replace("ws", "http", 1) if url.startswith(("ws:", "wss:")) else url
    return select_proxy(address, get_environ_proxies(address))


def _certificates() -> ssl.SSLContext:
    # Python from python.org on macOS starts without root certificates, so add
    # the ones requests uses to whatever the system provides.
    context = ssl.create_default_context()
    bundle = os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("CURL_CA_BUNDLE") or certifi.where()
    if os.path.isdir(bundle):
        context.load_verify_locations(capath=bundle)
    else:
        context.load_verify_locations(cafile=bundle)
    return context
