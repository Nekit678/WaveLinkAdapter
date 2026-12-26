"""Ordered local notification delivery, independent of server subscriptions."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextvars import ContextVar
from copy import deepcopy
from typing import TypeAlias, TypeVar

from ..protocol import NOTIFICATION_REGISTRY, JsonValue, WaveLinkEvent

_logger = logging.getLogger(__name__)
_handler_invocation: ContextVar[object] = ContextVar("handler_invocation", default=None)
T = TypeVar("T")
_Handler: TypeAlias = Callable[[T], Awaitable[None] | None]
EventHandler: TypeAlias = _Handler[JsonValue]
TypedEventHandler: TypeAlias = _Handler[WaveLinkEvent]


def _register(
    handlers: dict[str, list[_Handler[T]]], method: str, handler: _Handler[T]
) -> None:
    if not isinstance(method, str) or not method:
        raise ValueError("method must be a non-empty string")
    if not callable(handler):
        raise TypeError("handler must be callable")
    handlers.setdefault(method, []).append(handler)


def _remove(
    handlers: dict[str, list[_Handler[T]]], method: str, handler: _Handler[T]
) -> bool:
    registered = handlers.get(method)
    if not registered or handler not in registered:
        return False
    registered.remove(handler)
    if not registered:
        del handlers[method]
    return True


class EventDispatcher:
    """Run callbacks sequentially and bound the backlog of each typed stream."""

    def __init__(self) -> None:
        self._raw: dict[str, list[EventHandler]] = {}
        self._typed: dict[str, list[TypedEventHandler]] = {}
        self._streams: set[asyncio.Queue[WaveLinkEvent | None]] = set()
        self._owners: dict[object, asyncio.Task[None]] = {}
        self._closed = False

    @property
    def handler_owner(self) -> asyncio.Task[None] | None:
        """The session waiting for this handler or one of its child tasks."""
        return self._owners.get(_handler_invocation.get())

    def on(self, method: str, handler: EventHandler) -> None:
        _register(self._raw, method, handler)

    def off(self, method: str, handler: EventHandler) -> bool:
        return _remove(self._raw, method, handler)

    def on_typed(self, method: str, handler: TypedEventHandler) -> None:
        if method not in NOTIFICATION_REGISTRY:
            raise ValueError(f"Unsupported typed Wave Link event: {method}")
        _register(self._typed, method, handler)

    def off_typed(self, method: str, handler: TypedEventHandler) -> bool:
        return _remove(self._typed, method, handler)

    async def stream_events(
        self, method: str, *, queue_size: int = 256
    ) -> AsyncGenerator[WaveLinkEvent, None]:
        if type(queue_size) is not int or queue_size < 1:
            raise ValueError("queue_size must be a positive integer")
        queue: asyncio.Queue[WaveLinkEvent | None] = asyncio.Queue(queue_size)

        def enqueue(event: WaveLinkEvent) -> None:
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                _logger.warning(
                    "Dropping streamed %s because its queue is full", method
                )

        self.on_typed(method, enqueue)
        self._streams.add(queue)
        try:
            while not self._closed:
                event = await queue.get()
                queue.task_done()
                if event is None:
                    break
                yield event
        finally:
            self._streams.discard(queue)
            self.off_typed(method, enqueue)

    def discard_buffered(self) -> None:
        """Keep stream registrations but never mix samples from two connections."""
        for queue in self._streams:
            while not queue.empty():
                queue.get_nowait()
                queue.task_done()

    def close(self) -> None:
        self._closed = True
        self._typed.clear()
        self._raw.clear()
        for queue in self._streams:
            queue.put_nowait(None)
        self._streams.clear()

    async def dispatch(
        self, method: str, event: WaveLinkEvent | None, params: JsonValue
    ) -> None:
        if event is not None:
            await self._invoke(self._typed, method, event)
        await self._invoke(self._raw, method, params)

    async def _invoke(
        self, handlers: dict[str, list[_Handler[T]]], method: str, value: T
    ) -> None:
        task = asyncio.current_task()
        assert task is not None
        for handler in tuple(handlers.get(method, ())):
            if self._closed or task.cancelling():
                return
            try:
                # Await one child at a time to preserve order without giving the
                # handler the ability to cancel the session via current_task().
                await asyncio.create_task(self._run_handler(task, handler, value))
            except asyncio.CancelledError:
                if task.cancelling():
                    raise
                _logger.exception("Wave Link handler cancelled itself for %s", method)
            except Exception:
                _logger.exception("Wave Link handler failed for %s", method)

    async def _run_handler(
        self, owner: asyncio.Task[None], handler: _Handler[T], value: T
    ) -> None:
        # Child tasks inherit only the marker. Once the handler exits, surviving
        # tasks must neither retain the session nor bypass a later shutdown.
        invocation = object()
        token = _handler_invocation.set(invocation)
        self._owners[invocation] = owner
        try:
            result = handler(deepcopy(value))
            if inspect.isawaitable(result):
                await result
        finally:
            del self._owners[invocation]
            _handler_invocation.reset(token)
