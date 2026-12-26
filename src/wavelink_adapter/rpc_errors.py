"""Request failures shared by the RPC, session and public API layers."""

from __future__ import annotations

from typing import cast

from .transport import JsonValue, Request


class RequestError(RuntimeError):
    """An individual request failed without necessarily losing the connection."""

    def __init__(self, request: Request, reason: str) -> None:
        self.connection_id = request.connection_id
        self.request_id = request.request_id
        self.method = request.method
        self.reason = reason
        super().__init__(f"{self.method} (id={self.request_id}): {reason}")


class RpcError(RequestError):
    """The server returned a JSON-RPC error object."""

    def __init__(self, request: Request, error: dict[str, JsonValue]) -> None:
        self.error = error
        # Transport has validated the JSON-RPC error envelope.
        self.code = cast(int, error["code"])
        self.message = cast(str, error["message"])
        self.data = error.get("data")
        super().__init__(request, f"[{self.code}] {self.message}")


class InvalidResponseError(RequestError):
    """The transport recognized the request ID in a malformed response."""


class SendError(RequestError):
    """The transport could not encode or send the request."""
