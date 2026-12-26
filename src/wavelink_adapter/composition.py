"""Composition root for one Wave Link adapter and its background tasks."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from types import TracebackType

from .api import WaveLinkAPI
from .api.errors import public_errors
from .messaging import Messaging
from .protocol import Protocol
from .runtime import Runtime
from .transport import Transport
from .wave_link import WAVE_LINK_PROBE, discover_addresses

__all__ = ["WaveLinkAdapter"]


class WaveLinkAdapter:
    """Assemble one client and own its lifecycle across reconnects.

    Construction does no I/O. Transport calls addresses on each connection
    attempt and verifies candidates with the Wave Link application probe.
    The verified interface revision determines the command format for the
    lifetime of that connection, including after get_application_info().
    rpc_timeout applies to Messaging calls, including session restoration.
    The other settings configure Transport.

    Calls capture their parameters before yielding. Pending sends keep their
    order under backpressure. Cancelling a queued call prevents its send.
    Once sending starts, cancellation cannot undo the command on the server.

    Nested contexts share the API. The last context to exit stops the adapter.
    Explicit stop() ends the session even if a context is still open.
    """

    def __init__(
        self,
        *,
        addresses: Callable[[], Sequence[str]] = discover_addresses,
        rpc_timeout: float | None = 10.0,
        queue_size: int = 256,
        auto_reconnect: bool = True,
        open_timeout: float = 3.0,
        close_timeout: float = 3.0,
        probe_timeout: float = 10.0,
        send_timeout: float = 10.0,
        reconnect_initial_delay: float = 0.5,
        reconnect_max_delay: float = 10.0,
    ) -> None:
        if not callable(addresses):
            raise TypeError("addresses must be callable")
        self._transport = Transport(
            addresses,
            WAVE_LINK_PROBE,
            queue_size=queue_size,
            auto_reconnect=auto_reconnect,
            open_timeout=open_timeout,
            close_timeout=close_timeout,
            probe_timeout=probe_timeout,
            send_timeout=send_timeout,
            reconnect_initial_delay=reconnect_initial_delay,
            reconnect_max_delay=reconnect_max_delay,
        )
        self._messaging = Messaging(self._transport.ports, rpc_timeout=rpc_timeout)
        protocol = Protocol(self._messaging.port)
        self._runtime = Runtime(protocol.port)
        self._api = WaveLinkAPI(self._runtime.port)
        self._active_contexts = 0

    @property
    def api(self) -> WaveLinkAPI:
        """Return the same API before startup and across all connections."""
        return self._api

    async def start(self) -> WaveLinkAPI:
        """Start the background tasks and return the API without waiting for a session.

        Calling start again while running returns the same API. Wait for
        api.wait_until_ready() before sending commands.
        """
        try:
            with public_errors():
                self._messaging.start()
                self._runtime.start()
                self._transport.start()
        except BaseException:
            await self.stop()
            raise
        return self._api

    async def stop(self) -> None:
        """Stop all layers. Repeated stops are safe. Use a new adapter to restart."""
        # A handler's cleanup may take longer than the reconnect delay.
        self._transport.request_stop()
        # Keep each caller's handler context. A handler can itself request a
        # stop while an external caller is waiting for that handler to finish.
        cleanup = asyncio.create_task(self._stop_layers())
        cancelled = None
        while not cleanup.done():
            try:
                # Cancelling wait() leaves the cleanup task running.
                await asyncio.wait([cleanup])
            except asyncio.CancelledError as exc:
                cancelled = exc
        cleanup.result()
        if cancelled is not None:
            raise cancelled

    async def _stop_layers(self) -> None:
        try:
            await self._runtime.stop()
        finally:
            try:
                await self._messaging.stop()
            finally:
                await self._transport.stop(discard_unread=True)

    async def __aenter__(self) -> WaveLinkAPI:
        api = await self.start()
        self._active_contexts += 1
        return api

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._active_contexts -= 1
        if self._active_contexts == 0:
            await self.stop()
