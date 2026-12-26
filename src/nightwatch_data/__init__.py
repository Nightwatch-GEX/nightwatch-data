"""Python client for the Nightwatch Data API.

Run ``python -m nightwatch_data guide`` for instructions written for coding agents.
"""

from .agent import Agent, AsyncAgent
from .async_client import AsyncClient
from .budget import BudgetExceeded, Usage
from .catalog import Catalog
from .client import Client
from .errors import ApiError, ConnectionFailed, NightwatchError, StreamError
from .events import Event, Latest, LocalScope, ReaderStatus
from .research import Plan
from .response import Observation, observed
from .stream import Stream
from .version import __version__

__all__ = [
    "Agent",
    "ApiError",
    "AsyncAgent",
    "AsyncClient",
    "BudgetExceeded",
    "Catalog",
    "Client",
    "ConnectionFailed",
    "Event",
    "Latest",
    "LocalScope",
    "NightwatchError",
    "Observation",
    "Plan",
    "ReaderStatus",
    "Stream",
    "StreamError",
    "Usage",
    "__version__",
    "observed",
]
