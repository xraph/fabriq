"""Zero-dependency Python client for the Fabriq HTTP gateway."""

from .client import HEADER_BOOKMARK, FabriqClient
from .live import LiveWindow, iter_sse_events
from .models import (
    Command,
    CommandResult,
    ContextItem,
    ContextPack,
    FabriqError,
    FilterCond,
    GetResponse,
    ListQuery,
    ListResponse,
    LiveDelta,
    RecallRequest,
)

__all__ = [
    "HEADER_BOOKMARK",
    "Command",
    "CommandResult",
    "ContextItem",
    "ContextPack",
    "FabriqClient",
    "FabriqError",
    "FilterCond",
    "GetResponse",
    "ListQuery",
    "ListResponse",
    "LiveDelta",
    "LiveWindow",
    "RecallRequest",
    "iter_sse_events",
]
