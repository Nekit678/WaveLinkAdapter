"""Single-loop queues with a one-way interface for Messaging."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, Protocol, TypeVar

from .messages import Incoming, Notification, Request, SendFailed, SessionEvent, encode

T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)


class TransportStopped(ConnectionError):
    """No more items can be received or submitted on this transport."""


class Writer(Protocol):
    async def put(self, request: Request) -> None: ...


class Reader(Protocol[T_co]):
    async def get(self) -> T_co: ...


@dataclass(frozen=True, slots=True)
class TransportPorts:
    outgoing: Writer
    incoming: Reader[Incoming]
    notifications: Reader[Notification]
    session_events: Reader[SessionEvent]


@dataclass(frozen=True, slots=True)
class _Reader(Generic[T]):
    _get: Callable[[], Awaitable[T]]

    async def get(self) -> T:
        return await self._get()


@dataclass(frozen=True, slots=True)
class _Writer:
    _put: Callable[[Request], Awaitable[None]]

    async def put(self, request: Request) -> None:
        await self._put(request)


class _Queue(Generic[T]):
    """Bounded FIFO with wakeup on shutdown, including on Python 3.11 and 3.12."""

    def __init__(self, size: int) -> None:
        self._size = size
        self._items: deque[T] = deque()
        self._changed = asyncio.Event()
        self._closed = False

    def close(self) -> None:
        self._closed = True
        self._changed.set()

    def clear(self) -> None:
        self._items.clear()
        self._changed.set()

    async def _wait(self) -> None:
        # No await between testing the queue and registering for the next change.
        if self._closed:
            raise TransportStopped
        self._changed.clear()
        await self._changed.wait()

    async def get(self) -> T:
        while not self._items:
            await self._wait()
        item = self._items.popleft()
        self._changed.set()
        return item

    def try_put(self, item: T) -> bool:
        if self._closed:
            raise TransportStopped
        if len(self._items) >= self._size:
            return False
        self._append(item)
        return True

    def _append(self, item: T) -> None:
        self._items.append(item)
        self._changed.set()

    async def put(self, item: T) -> None:
        while not self.try_put(item):
            await self._wait()


class _Inbox(_Queue[Incoming]):
    """Keep the reader's and writer's in-flight items across cancellation."""

    def __init__(self, size: int) -> None:
        super().__init__(size)
        self._pending: deque[Incoming] = deque()

    async def put(self, item: Incoming) -> None:
        self._pending.append(item)
        while self._pending[0] is not item:
            await self._wait()
        await super().put(item)
        self._pending.popleft()

    def close(self) -> None:
        # Both producers have stopped. Each could be waiting on at most one item.
        self._items.extend(self._pending)
        self._pending.clear()
        super().close()


@dataclass(frozen=True, slots=True)
class _QueuedRequest:
    request: Request
    payload: str | SendFailed


class _Outbox(_Queue[_QueuedRequest]):
    def __init__(self, size: int) -> None:
        super().__init__(size)
        self.connection_id: int | None = None
        self._admission = asyncio.Lock()

    def close(self) -> None:
        self.disconnect()
        super().close()

    def disconnect(self) -> None:
        self.connection_id = None
        self.clear()

    def _check_request(self, request: Request) -> bool:
        if self._closed:
            raise TransportStopped
        if self.connection_id != request.connection_id:
            raise ConnectionError("Request belongs to an inactive connection")
        if request.expired():
            raise TimeoutError("Request expired before enqueue")
        return not request.cancelled.is_set()

    async def submit(self, request: Request) -> None:
        if not self._check_request(request):
            return
        # Only the oldest producer waits for space. A new submit must not
        # overtake that producer between its wakeup and its next loop turn.
        async with asyncio.timeout_at(request.deadline), self._admission:
            while True:
                if not self._check_request(request):
                    return
                if len(self._items) < self._size:
                    break
                await self._wait()

            # Freeze the wire data at admission. Cancellation stays live until send.
            payload: str | SendFailed
            try:
                payload = encode(request.request_id, request.method, request.params)
            except (TypeError, ValueError, RecursionError) as exc:
                payload = SendFailed(
                    request.connection_id,
                    request.request_id,
                    f"{type(exc).__name__}: {exc}",
                )
            self._append(_QueuedRequest(request, payload))

    async def next_request(self) -> _QueuedRequest | None:
        while self.connection_id is not None:
            if self._items:
                return await self.get()
            await self._wait()
        return None


class _Queues:
    def __init__(self, size: int) -> None:
        self.outgoing = _Outbox(size)
        self.incoming = _Inbox(size)
        self.notifications = _Queue[Notification](size)
        self.session_events = _Queue[SessionEvent](size)
        self.ports = TransportPorts(
            outgoing=_Writer(self.outgoing.submit),
            incoming=_Reader(self.incoming.get),
            notifications=_Reader(self.notifications.get),
            session_events=_Reader(self.session_events.get),
        )

    def close(self, *, discard_unread: bool = False) -> None:
        self.outgoing.close()
        self.incoming.close()
        self.notifications.close()
        self.session_events.close()
        if discard_unread:
            self.incoming.clear()
            self.notifications.clear()
            self.session_events.clear()
