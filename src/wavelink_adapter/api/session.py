"""Access one Runtime session without owning the adapter's lifecycle."""

from __future__ import annotations

from collections.abc import AsyncGenerator

from ..protocol import DynamicMethod, JsonValue, MethodResult
from ..protocol.models import JsonModel
from ..runtime import RuntimePort, SessionStatus, StateSnapshot
from .errors import invoke


class SessionAPI:
    """Readiness, detached state and dynamic calls."""

    def __init__(self, runtime: RuntimePort) -> None:
        self._runtime = runtime

    @property
    def is_ready(self) -> bool:
        """Whether the current session can accept operations."""
        return self._runtime.is_ready

    @property
    def session(self) -> SessionStatus:
        """Current session, including restoration results while ready."""
        return self._runtime.session

    async def wait_until_ready(self, timeout: float | None = None) -> SessionStatus:
        """Wait for calls to be allowed and return this session's recovery report."""
        await invoke(self._runtime.wait_until_ready(timeout))
        return self.session

    def stream_sessions(
        self, *, queue_size: int = 256
    ) -> AsyncGenerator[SessionStatus, None]:
        """Yield current status then transitions. Overflow evicts the oldest status."""
        return self._runtime.stream_sessions(queue_size=queue_size)

    @property
    def snapshot(self) -> StateSnapshot:
        """Read a detached copy of the current session's cache without an RPC."""
        return self._runtime.state

    async def call(
        self,
        method: str,
        params: JsonModel | JsonValue = None,
        *,
        timeout: float | None = None,
    ) -> MethodResult | JsonValue:
        """Use models for registered operations and JSON for unknown operations."""
        if not isinstance(method, str) or not method:
            raise ValueError("method must be a non-empty string")
        return await invoke(
            self._runtime.call(DynamicMethod(method), params, timeout=timeout)
        )
