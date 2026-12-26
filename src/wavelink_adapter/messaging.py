"""Correlate RPC calls and relay raw events over the four transport ports."""

from __future__ import annotations

import asyncio
import math
from collections import Counter
from dataclasses import dataclass
from typing import Protocol, cast

from .transport import (
    Connected,
    ConnectionFailed,
    Disconnected,
    Incoming,
    InvalidResponse,
    JsonValue,
    Notification,
    Request,
    SendFailed,
    SessionEvent,
    TransportPorts,
    TransportStopped,
    Writer,
)

__all__ = [
    "Connected",
    "ConnectionFailed",
    "Disconnected",
    "InvalidResponseError",
    "JsonValue",
    "Messaging",
    "MessagingPort",
    "MessagingStopped",
    "Notification",
    "RequestError",
    "ResponseInfo",
    "RpcError",
    "SendError",
    "SessionEvent",
]


@dataclass(slots=True)
class ResponseInfo:
    """Local receipt time of a successful RPC reply. Use one instance per call."""

    received_at_ns: int | None = None


class MessagingPort(Protocol):
    """RPC and event operations available to the Protocol layer."""

    async def call(
        self,
        method: str,
        params: JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> JsonValue: ...

    async def next_notification(self) -> Notification: ...

    async def next_session_event(self) -> SessionEvent: ...


@dataclass(frozen=True, slots=True)
class _MessagingPort:
    """Keep lifecycle methods off the object passed to the upper layer."""

    _messaging: MessagingPort

    async def call(
        self,
        method: str,
        params: JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> JsonValue:
        return await self._messaging.call(
            method,
            params,
            timeout=timeout,
            expected_connection_id=expected_connection_id,
            response_info=response_info,
        )

    async def next_notification(self) -> Notification:
        return await self._messaging.next_notification()

    async def next_session_event(self) -> SessionEvent:
        return await self._messaging.next_session_event()


class MessagingStopped(ConnectionError):
    """Messaging has stopped or the transport has closed its ports."""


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


class _Reply(asyncio.Future[Incoming]):
    """Mark the request synchronously when Task.cancel() cancels its waiter."""

    def __init__(self, request_cancelled: asyncio.Event) -> None:
        super().__init__()
        self._request_cancelled = request_cancelled

    def cancel(self, msg: object = None) -> bool:
        # A writer already scheduled to run can beat the caller's finally block.
        if not super().cancel(msg):
            return False
        self._request_cancelled.set()
        return True


@dataclass(slots=True)
class _Pending:
    request: Request
    reply: asyncio.Future[Incoming]

    async def submit(self, outgoing: Writer) -> None:
        # Admission can block. Its failure, a reply and a disconnect must
        # all wake the same waiter, even if the caller has no timeout.
        if self.reply.done():
            return
        try:
            await outgoing.put(self.request)
        except Exception as exc:
            if not self.reply.done():
                self.reply.set_exception(exc)


def _validate_timeout(timeout: float | None) -> None:
    if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
        raise ValueError("timeout must be finite and positive or None")


class Messaging:
    """One messaging lifetime. The owner starts and stops Transport separately."""

    def __init__(
        self, ports: TransportPorts, *, rpc_timeout: float | None = 10.0
    ) -> None:
        _validate_timeout(rpc_timeout)
        self._ports = ports
        self._rpc_timeout = rpc_timeout
        self._task: asyncio.Task[None] | None = None
        self._stopped = False
        self._transport_closed = False
        self._connection_id: int | None = None
        self._last_delivered_connection_id: int | None = None
        self._next_id = 1
        self._pending: dict[tuple[int, int], _Pending] = {}
        self._events: asyncio.Queue[SessionEvent] = asyncio.Queue(maxsize=256)
        self._event_available = asyncio.Event()
        self._notification_lock = asyncio.Lock()
        self._notification: asyncio.Task[Notification] | None = None
        self._counts: Counter[int] = Counter()
        self._progress = asyncio.Event()
        self._port = _MessagingPort(self)

    @property
    def port(self) -> MessagingPort:
        """Return the same Protocol-facing handle across reconnects."""
        return self._port

    def start(self) -> None:
        """Start processing replies and connection transitions in the current loop."""
        if self._stopped:
            raise MessagingStopped
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="WaveLinkMessaging")

    async def stop(self) -> None:
        """Interrupt pending calls and readers without stopping the transport."""
        task = self._task
        if not self._stopped:
            self._finish()
            if task is not None:
                task.cancel()
        if self._notification is not None:
            await asyncio.gather(self._notification, return_exceptions=True)
            self._notification = None
        if task is not None:
            await asyncio.wait([task])
            self._task = None
            self._counts.clear()
            while not self._events.empty():
                self._events.get_nowait()
            if not task.cancelled():
                task.result()

    async def call(
        self,
        method: str,
        params: JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> JsonValue:
        """Submit once, optionally binding a sequence of calls to one connection."""
        if not isinstance(method, str) or not method:
            raise ValueError("method must be a non-empty string")
        if response_info is not None:
            if not isinstance(response_info, ResponseInfo):
                raise TypeError("response_info must be ResponseInfo or None")
            response_info.received_at_ns = None
        _validate_timeout(timeout)
        if expected_connection_id is not None and (
            type(expected_connection_id) is not int or expected_connection_id < 1
        ):
            raise ValueError("expected_connection_id must be a positive integer")
        if self._stopped:
            raise MessagingStopped
        if self._connection_id is None:
            raise ConnectionError("No active connection")
        # The session reader may still be processing the previous Connected.
        # Check before allocating an ID, without yielding before Request captures it.
        if expected_connection_id is None:
            expected_connection_id = self._last_delivered_connection_id
        if (
            expected_connection_id is not None
            and expected_connection_id != self._connection_id
        ):
            raise ConnectionError(
                f"{method} expected connection {expected_connection_id}, "
                f"active connection is {self._connection_id}"
            )

        loop = asyncio.get_running_loop()
        duration = self._rpc_timeout if timeout is None else timeout
        deadline = None if duration is None else loop.time() + duration
        request = Request(self._connection_id, self._next_id, method, params, deadline)
        self._next_id += 1
        key = (request.connection_id, request.request_id)
        pending = _Pending(request, _Reply(request.cancelled))
        self._pending[key] = pending
        submit = asyncio.create_task(pending.submit(self._ports.outgoing))
        try:
            async with asyncio.timeout_at(deadline):
                message = await pending.reply
        except TimeoutError as exc:
            raise TimeoutError(f"{method} (id={request.request_id}) timed out") from exc
        except TransportStopped as exc:
            raise MessagingStopped from exc
        finally:
            if self._pending.pop(key, None) is not None:
                request.cancelled.set()
                pending.reply.cancel()
            if not submit.done():
                submit.cancel()
                await asyncio.gather(submit, return_exceptions=True)

        if isinstance(message, InvalidResponse):
            raise InvalidResponseError(request, message.reason)
        if isinstance(message, SendFailed):
            raise SendError(request, message.reason)
        if message.error is not None:
            raise RpcError(request, message.error)
        if response_info is not None:
            response_info.received_at_ns = message.received_at_ns
        return message.result

    async def next_session_event(self) -> SessionEvent:
        """Read a connection transition after accounting for its pending calls."""
        # Dequeue in the caller so cancelling the wait cannot lose a transition.
        while self._events.empty():
            if self._stopped:
                raise MessagingStopped
            if self._task is None:
                raise ConnectionError("Messaging has not started")
            self._event_available.clear()
            await self._event_available.wait()
        event = self._events.get_nowait()
        if isinstance(event, Connected):
            self._last_delivered_connection_id = event.connection_id
        return event

    async def next_notification(self) -> Notification:
        """Read on demand, leaving notification buffering and overflow to Transport."""
        async with self._notification_lock:
            if self._stopped and (not self._transport_closed or self._task is None):
                raise MessagingStopped
            if self._task is None:
                raise ConnectionError("Messaging has not started")
            # Keep one read across consumer cancellation. A notification already
            # removed from the port must still reach the next consumer.
            if self._notification is None:
                self._notification = asyncio.create_task(
                    self._ports.notifications.get()
                )
            read = self._notification
            try:
                notification = await asyncio.shield(read)
            except asyncio.CancelledError:
                if read.cancelled():
                    raise MessagingStopped from None
                raise
            except TransportStopped as exc:
                self._notification = None
                raise MessagingStopped from exc
            self._notification = None
            return notification

    def _finish(self) -> None:
        self._stopped = True
        if not self._transport_closed and self._notification is not None:
            self._notification.cancel()
        self._event_available.set()
        self._fail_pending(None)

    async def _run(self) -> None:
        try:
            async with asyncio.TaskGroup() as group:
                incoming = group.create_task(self._read_incoming())
                await self._read_sessions(incoming)
            self._transport_closed = True
        finally:
            self._finish()

    async def _read_incoming(self) -> None:
        try:
            while True:
                message = await self._ports.incoming.get()
                # Count even duplicate and late replies. This reader can also
                # run ahead of Connected on the independent session port.
                self._counts[message.connection_id] += 1
                self._progress.set()
                key = (message.connection_id, message.request_id)
                pending = self._pending.get(key)
                if pending is not None and not pending.reply.done():
                    del self._pending[key]
                    pending.reply.set_result(message)
        except TransportStopped:
            self._progress.set()

    async def _read_sessions(self, incoming: asyncio.Task[None]) -> None:
        try:
            while True:
                event = await self._ports.session_events.get()
                if isinstance(event, Connected):
                    self._connection_id = event.connection_id
                    self._next_id = 1
                elif isinstance(event, Disconnected):
                    self._connection_id = None
                    while self._counts[event.connection_id] < event.incoming_count:
                        if incoming.done():
                            break
                        self._progress.clear()
                        await self._progress.wait()
                    del self._counts[event.connection_id]
                    self._fail_pending(event)
                await self._events.put(event)
                self._event_available.set()
        except TransportStopped:
            # Explicit transport shutdown may have no Disconnected. The task
            # group still drains incoming before failing unanswered calls.
            self._connection_id = None

    def _fail_pending(self, event: Disconnected | None) -> None:
        for pending in self._pending.values():
            request = pending.request
            request.cancelled.set()
            if pending.reply.done():
                continue
            if event is None:
                pending.reply.set_exception(MessagingStopped())
            else:
                pending.reply.set_exception(
                    ConnectionError(
                        f"{request.method} (id={request.request_id}): {event.reason}"
                    )
                )
        self._pending.clear()
