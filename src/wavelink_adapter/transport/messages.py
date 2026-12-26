"""JSON-RPC envelopes and local messages exchanged with Messaging."""

from __future__ import annotations

import asyncio
import json
import logging
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from time import monotonic_ns
from typing import TypeAlias

JsonValue: TypeAlias = (
    str | int | float | bool | None | list["JsonValue"] | dict[str, "JsonValue"]
)
_logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Probe:
    """Service handshake settings and a validator that raises ValueError on rejection."""

    method: str
    validate: Callable[[JsonValue], None]
    params: JsonValue = None
    origin: str | None = field(default=None, kw_only=True)
    max_size: int = field(default=1024 * 1024, kw_only=True)

    def __post_init__(self) -> None:
        if self.origin is not None and (
            not isinstance(self.origin, str)
            or not self.origin
            or not self.origin.isascii()
            or not self.origin.isprintable()
        ):
            raise ValueError(
                "origin must be a non-empty printable ASCII string or None"
            )
        if type(self.max_size) is not int or self.max_size < 1:
            raise ValueError("max_size must be a positive integer")


@dataclass(frozen=True, slots=True)
class Request:
    """Messaging assigns a positive ID and an optional loop.time() deadline."""

    connection_id: int
    request_id: int
    method: str
    params: JsonValue = None
    deadline: float | None = None
    cancelled: asyncio.Event = field(default_factory=asyncio.Event, compare=False)

    def __post_init__(self) -> None:
        if type(self.connection_id) is not int or self.connection_id < 1:
            raise ValueError("connection_id must be a positive integer")
        if type(self.request_id) is not int or self.request_id < 1:
            raise ValueError("request_id must be a positive integer")
        if self.deadline is not None and not math.isfinite(self.deadline):
            raise ValueError("deadline must be finite")

    def expired(self) -> bool:
        return (
            self.deadline is not None
            and asyncio.get_running_loop().time() >= self.deadline
        )


@dataclass(frozen=True, slots=True)
class Response:
    connection_id: int
    request_id: int
    result: JsonValue = None
    error: dict[str, JsonValue] | None = None
    # Stamp both kinds of frames before they enter independently consumed queues.
    received_at_ns: int = field(
        default_factory=monotonic_ns, compare=False, kw_only=True
    )


@dataclass(frozen=True, slots=True)
class InvalidResponse:
    """Malformed response envelope with a usable request ID."""

    connection_id: int
    request_id: int
    reason: str


@dataclass(frozen=True, slots=True)
class SendFailed:
    connection_id: int
    request_id: int
    reason: str


@dataclass(frozen=True, slots=True)
class Notification:
    connection_id: int
    method: str
    params: JsonValue
    received_at_ns: int = field(
        default_factory=monotonic_ns, compare=False, kw_only=True
    )


@dataclass(frozen=True, slots=True)
class Connected:
    connection_id: int
    address: str
    result: JsonValue


@dataclass(frozen=True, slots=True)
class Disconnected:
    """Process incoming_count items for this connection before failing pending calls."""

    connection_id: int
    reason: str
    incoming_count: int


@dataclass(frozen=True, slots=True)
class ConnectionFailed:
    reason: str


Incoming: TypeAlias = Response | InvalidResponse | SendFailed
SessionEvent: TypeAlias = Connected | Disconnected | ConnectionFailed


def encode(request_id: int, method: str, params: JsonValue) -> str:
    if not isinstance(method, str) or not method:
        raise ValueError("method must be a non-empty string")
    return json.dumps(
        {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params},
        allow_nan=False,
    )


def _finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite JSON number")
    return number


def decode(
    raw: str | bytes, connection_id: int
) -> Response | InvalidResponse | Notification | None:
    """Report malformed replies by ID without exposing the original payload."""
    try:
        data = json.loads(raw, parse_float=_finite_float, parse_constant=_finite_float)
    except (ValueError, RecursionError):
        _logger.warning("Ignoring invalid JSON in WebSocket message")
        return None

    if not isinstance(data, dict):
        return None
    if "id" not in data:
        method = data.get("method")
        if (
            data.get("jsonrpc") == "2.0"
            and isinstance(method, str)
            and method
            and "result" not in data
            and "error" not in data
        ):
            return Notification(connection_id, method, data.get("params", {}))
        return None

    request_id = data["id"]
    if type(request_id) is not int or request_id < 0:
        return None
    if "method" in data:
        # A server request can legitimately reuse the ID of an outbound call.
        if "result" not in data and "error" not in data:
            return None
        return InvalidResponse(
            connection_id, request_id, "Unexpected method in response"
        )
    if data.get("jsonrpc") != "2.0":
        return InvalidResponse(connection_id, request_id, "Expected JSON-RPC 2.0")
    if ("result" in data) == ("error" in data):
        return InvalidResponse(
            connection_id, request_id, "Expected exactly one of result or error"
        )
    if "result" in data:
        return Response(connection_id, request_id, result=data["result"])
    error = data["error"]
    if (
        isinstance(error, dict)
        and type(error.get("code")) is int
        and isinstance(error.get("message"), str)
    ):
        return Response(connection_id, request_id, error=error)
    return InvalidResponse(
        connection_id, request_id, "Expected error with integer code and string message"
    )
