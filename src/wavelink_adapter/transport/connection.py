"""WebSocket discovery, verification, duplex I/O and reconnect lifecycle."""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Callable, Sequence

import websockets
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException
from websockets.typing import Origin

from .._tasks import finish_task
from .messages import (
    Connected,
    ConnectionFailed,
    Disconnected,
    Incoming,
    InvalidResponse,
    JsonValue,
    Notification,
    Probe,
    Response,
    SendFailed,
    decode,
    encode,
)
from .ports import TransportPorts, TransportStopped, _Queues

_logger = logging.getLogger(__name__)
_PROBE_ID = 0


def _reason(exc: Exception) -> str:
    message = str(exc)
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


async def _close(socket: ClientConnection, timeout: float) -> None:
    # WebSocket flow control can block the close frame before the library
    # starts enforcing its handshake timeout.
    try:
        async with asyncio.timeout(timeout):
            await socket.close()
    except TimeoutError:
        socket.transport.abort()
        await socket.wait_closed()


class _Session:
    """Keep both directions alive until all received replies are accounted for."""

    def __init__(
        self,
        socket: ClientConnection,
        connection_id: int,
        queues: _Queues,
        send_timeout: float,
        close_timeout: float,
    ) -> None:
        self._socket = socket
        self._id = connection_id
        self._queues = queues
        self._send_timeout = send_timeout
        self._close_timeout = close_timeout
        self._closing: asyncio.Task[None] | None = None
        self._incoming_count = 0

    async def close(self) -> None:
        # A failed send and adapter shutdown share a single closing deadline.
        if self._closing is None:
            self._closing = asyncio.create_task(
                _close(self._socket, self._close_timeout)
            )
        await finish_task(self._closing)

    async def _record(self, item: Incoming) -> None:
        await self._queues.incoming.put(item)
        self._incoming_count += 1

    async def run(self) -> Disconnected:
        # All queued notifications predate this verified connection. They must
        # not displace its first events while Runtime restores subscriptions.
        self._queues.notifications.clear()
        self._queues.outgoing.connection_id = self._id
        reason = "WebSocket closed by peer"
        async with asyncio.TaskGroup() as group:
            writer = group.create_task(self._write())
            try:
                async for raw in self._socket:
                    message = decode(raw, self._id)
                    if (
                        isinstance(message, (Response, InvalidResponse))
                        and message.request_id != _PROBE_ID
                    ):
                        await self._record(message)
                    elif isinstance(
                        message, Notification
                    ) and not self._queues.notifications.try_put(message):
                        _logger.warning(
                            "Dropping notification %.128r because the queue is full",
                            message.method,
                        )
            except (OSError, WebSocketException) as exc:
                reason = _reason(exc)
            finally:
                self._queues.outgoing.disconnect()

        # A concurrent send failure can still be waiting for space in incoming.
        return Disconnected(self._id, writer.result() or reason, self._incoming_count)

    async def _write(self) -> str | None:
        outbox = self._queues.outgoing
        while (queued := await outbox.next_request()) is not None:
            request = queued.request
            if request.cancelled.is_set() or request.expired():
                continue
            if isinstance(queued.payload, SendFailed):
                await self._record(queued.payload)
                continue
            try:
                async with asyncio.timeout(self._send_timeout):
                    await self._socket.send(queued.payload)
            except (OSError, WebSocketException) as exc:
                reason = _reason(exc)
                outbox.disconnect()
                # Record the failure before close can be interrupted. A full inbox
                # must still allow the closing handshake to release the reader.
                async with asyncio.TaskGroup() as group:
                    group.create_task(self.close())
                    await self._record(SendFailed(self._id, request.request_id, reason))
                return reason
        return None


class Transport:
    """One transport lifetime. Only pass ports to Messaging."""

    def __init__(
        self,
        addresses: Callable[[], Sequence[str]],
        probe: Probe,
        *,
        queue_size: int = 256,
        auto_reconnect: bool = True,
        open_timeout: float = 3.0,
        close_timeout: float = 3.0,
        probe_timeout: float = 10.0,
        send_timeout: float = 10.0,
        reconnect_initial_delay: float = 0.5,
        reconnect_max_delay: float = 10.0,
    ) -> None:
        if type(queue_size) is not int or queue_size < 1:
            raise ValueError("queue_size must be a positive integer")
        for name, value in (
            ("open_timeout", open_timeout),
            ("close_timeout", close_timeout),
            ("probe_timeout", probe_timeout),
            ("send_timeout", send_timeout),
            ("reconnect_initial_delay", reconnect_initial_delay),
            ("reconnect_max_delay", reconnect_max_delay),
        ):
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and positive")
        if reconnect_initial_delay > reconnect_max_delay:
            raise ValueError(
                "reconnect_initial_delay cannot exceed reconnect_max_delay"
            )

        self._addresses = addresses
        self._probe_payload = encode(_PROBE_ID, probe.method, probe.params)
        self._validate = probe.validate
        self._origin = Origin(probe.origin) if probe.origin is not None else None
        self._max_size = probe.max_size
        self._auto_reconnect = auto_reconnect
        self._open_timeout = open_timeout
        self._close_timeout = close_timeout
        self._probe_timeout = probe_timeout
        self._send_timeout = send_timeout
        self._initial_delay = reconnect_initial_delay
        self._max_delay = reconnect_max_delay
        self._queues = _Queues(queue_size)
        self._task: asyncio.Task[None] | None = None
        self._stopped = False

    @property
    def ports(self) -> TransportPorts:
        """Return the same four handles across all connection attempts."""
        return self._queues.ports

    def start(self) -> None:
        """Start in the current event loop. Observe readiness via session_events."""
        if self._stopped:
            raise TransportStopped
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="WaveLinkTransport")

    def request_stop(self) -> None:
        """Cancel connection attempts and reject sends now. Await stop() to finish."""
        if not self._stopped:
            self._stopped = True
            # Reject new commands immediately. The other queues still have producers
            # until the session's TaskGroup has finished cancelling both directions.
            self._queues.outgoing.close()
            if self._task is not None:
                self._task.cancel()

    async def stop(self, *, discard_unread: bool = False) -> None:
        """Close the socket and ports. Keep unread data unless the owner is done."""
        self.request_stop()
        task = self._task
        try:
            if task is not None:
                await finish_task(task, allow_cancelled=True)
        finally:
            # A cancelled task can retain the socket in its traceback.
            self._task = None
            # A task cancelled before its first step doesn't run its finally block.
            self._queues.close(discard_unread=discard_unread)

    async def _run(self) -> None:
        connection_id = 1
        delay = self._initial_delay
        try:
            while True:
                event = await self._attempt(connection_id)
                await self._queues.session_events.put(event)
                if not self._auto_reconnect:
                    return
                if isinstance(event, Disconnected):
                    connection_id += 1
                    delay = self._initial_delay
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_delay)
        finally:
            self._stopped = True
            self._queues.close()

    async def _attempt(self, connection_id: int) -> Disconnected | ConnectionFailed:
        try:
            addresses = await asyncio.to_thread(self._addresses)
        except (OSError, ValueError) as exc:
            return ConnectionFailed(_reason(exc))

        errors: list[str] = []
        for address in addresses:
            session = None
            try:
                socket = await websockets.connect(
                    address,
                    origin=self._origin,
                    max_size=self._max_size,
                    ping_interval=20,
                    ping_timeout=20,
                    open_timeout=self._open_timeout,
                    close_timeout=self._close_timeout,
                    proxy=None,
                )
                session = _Session(
                    socket,
                    connection_id,
                    self._queues,
                    self._send_timeout,
                    self._close_timeout,
                )
                async with asyncio.timeout(self._probe_timeout):
                    result = await self._verify(socket, connection_id)
            except (OSError, WebSocketException, ValueError) as exc:
                errors.append(f"{address}: {_reason(exc)}")
            else:
                await self._queues.session_events.put(
                    Connected(connection_id, address, result)
                )
                return await session.run()
            finally:
                if session is not None:
                    await session.close()

        return ConnectionFailed("; ".join(errors) or "No candidate addresses")

    async def _verify(self, socket: ClientConnection, connection_id: int) -> JsonValue:
        await socket.send(self._probe_payload)
        async for raw in socket:
            message = decode(raw, connection_id)
            if (
                not isinstance(message, (Response, InvalidResponse))
                or message.request_id != _PROBE_ID
            ):
                continue
            if isinstance(message, InvalidResponse):
                raise ConnectionError(f"Invalid probe response: {message.reason}")
            if message.error is not None:
                raise ConnectionError(
                    f"Probe RPC failed with code {message.error['code']}"
                )
            self._validate(message.result)
            return message.result
        raise ConnectionError("WebSocket closed during verification")
