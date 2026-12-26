"""Coordinate one Wave Link session over a Protocol port."""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import AsyncGenerator
from copy import deepcopy
from dataclasses import dataclass
from time import monotonic_ns
from typing import Protocol, cast

from ..protocol import (
    Connected,
    ContractError,
    Disconnected,
    DynamicMethod,
    JsonValue,
    MessagingStopped,
    MethodResult,
    ProtocolNotification,
    ProtocolPort,
    ResponseInfo,
    SetPluginInfoParams,
    WaveLinkCalls,
    WaveLinkEvent,
    application_info_from_probe,
    prepare_revision_three_call,
)
from ..protocol.models import JsonModel, SubscriptionUpdate
from ..rpc_errors import RequestError
from .events import EventDispatcher, EventHandler, TypedEventHandler
from .session import SessionMonitor, SessionStatus, restoration_result
from .state import CACHED_READS, State, StateSnapshot
from .subscriptions import Subscriptions

_logger = logging.getLogger(__name__)


class RuntimeStopped(ConnectionError):
    """The runtime has stopped and will not open another session."""


class RuntimePort(WaveLinkCalls, Protocol):
    """Operations available to the API without control over the layer lifecycle."""

    @property
    def is_ready(self) -> bool: ...

    @property
    def connection_id(self) -> int | None: ...

    async def wait_until_ready(self, timeout: float | None = None) -> int: ...

    @property
    def session(self) -> SessionStatus: ...

    def stream_sessions(
        self, *, queue_size: int = 256
    ) -> AsyncGenerator[SessionStatus, None]: ...

    @property
    def state(self) -> StateSnapshot: ...

    def on(self, method: str, handler: EventHandler) -> None: ...

    def off(self, method: str, handler: EventHandler) -> bool: ...

    def on_typed(self, method: str, handler: TypedEventHandler) -> None: ...

    def off_typed(self, method: str, handler: TypedEventHandler) -> bool: ...

    def stream_events(
        self, method: str, *, queue_size: int = 256
    ) -> AsyncGenerator[WaveLinkEvent, None]: ...


@dataclass(frozen=True)
class _RuntimePort:
    __slots__ = ("_runtime",)
    _runtime: Runtime

    @property
    def is_ready(self) -> bool:
        return self.session.is_ready

    @property
    def connection_id(self) -> int | None:
        return self._runtime._connection_id

    @property
    def session(self) -> SessionStatus:
        return self._runtime._sessions.current

    def stream_sessions(
        self, *, queue_size: int = 256
    ) -> AsyncGenerator[SessionStatus, None]:
        return self._runtime._sessions.stream(queue_size)

    @property
    def state(self) -> StateSnapshot:
        return self._runtime._state.snapshot()

    async def wait_until_ready(self, timeout: float | None = None) -> int:
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("timeout must be finite and positive or None")
        async with asyncio.timeout(timeout):
            return await self._runtime._wait_ready()

    async def call(
        self,
        method: str,
        params: JsonModel | JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> MethodResult | JsonValue:
        return await self._runtime._call(
            method, params, timeout, expected_connection_id, response_info
        )

    def on(self, method: str, handler: EventHandler) -> None:
        self._runtime._check_open()
        self._runtime._events.on(method, handler)

    def off(self, method: str, handler: EventHandler) -> bool:
        return self._runtime._events.off(method, handler)

    def on_typed(self, method: str, handler: TypedEventHandler) -> None:
        self._runtime._check_open()
        self._runtime._events.on_typed(method, handler)

    def off_typed(self, method: str, handler: TypedEventHandler) -> bool:
        return self._runtime._events.off_typed(method, handler)

    def stream_events(
        self, method: str, *, queue_size: int = 256
    ) -> AsyncGenerator[WaveLinkEvent, None]:
        return self._runtime._events.stream_events(method, queue_size=queue_size)


class Runtime:
    """Own readiness, subscriptions, state and notification delivery for one client."""

    def __init__(self, protocol: ProtocolPort) -> None:
        self._protocol = protocol
        self._subscriptions = Subscriptions()
        self._events = EventDispatcher()
        self._state = State()
        self._sessions = SessionMonitor()
        self._changed = asyncio.Event()
        self._stopped = False
        self._task: asyncio.Task[None] | None = None
        self._reader: asyncio.Task[None] | None = None
        self._workers: set[asyncio.Task[None]] = set()
        self._early_notification: ProtocolNotification | None = None
        self._calls: set[asyncio.Task[MethodResult | JsonValue]] = set()
        self._port = cast(RuntimePort, _RuntimePort(self))

    @property
    def port(self) -> RuntimePort:
        """Return the same API-facing handle across reconnects."""
        return self._port

    @property
    def _connection_id(self) -> int | None:
        status = self._sessions.current
        if status.phase in ("restoring", "ready"):
            return status.connection_id
        return None

    def _check_open(self) -> None:
        if self._stopped:
            raise RuntimeStopped(
                self._sessions.current.reason or "Wave Link session closed"
            )

    def start(self) -> None:
        """Start watching for connections after Messaging has started."""
        self._check_open()
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="WaveLinkRuntime")

    async def stop(self) -> None:
        """Interrupt local work without stopping Protocol or its dependencies."""
        # A handler cannot join the session that is awaiting it.
        in_handler = self._events.handler_owner is not None
        self._finish()
        for call in self._calls:
            call.cancel()
        if self._calls:
            await asyncio.wait(self._calls)
        task = self._task
        if task is not None and not in_handler:
            await asyncio.wait([task])
            self._task = None
            if not task.cancelled():
                task.result()

    def _finish(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        # A one-shot connection can fail and stop before a readiness waiter runs.
        self._reset_session(
            SessionStatus("stopped", reason=self._sessions.current.reason)
        )
        self._subscriptions = Subscriptions()
        self._early_notification = None
        self._events.close()
        self._changed.set()
        if self._reader is not None and self._reader is not asyncio.current_task():
            self._reader.cancel()
        self._reader = None

    def _reset_session(self, status: SessionStatus) -> None:
        self._sessions.publish(status)
        self._state = State()
        self._events.discard_buffered()
        owner = self._events.handler_owner
        current = asyncio.current_task()
        for worker in self._workers:
            if (
                worker is not owner
                and worker is not current
                and not worker.cancelling()
            ):
                worker.cancel()

    async def _wait_ready(self) -> int:
        while True:
            self._check_open()
            if self._task is None:
                raise ConnectionError("Runtime has not started")
            status = self._sessions.current
            if status.is_ready and status.connection_id is not None:
                return status.connection_id
            self._changed.clear()
            await self._changed.wait()

    async def _run(self) -> None:
        async with asyncio.TaskGroup() as group:
            self._reader = group.create_task(
                self._read_sessions(group), name="WaveLinkSessions"
            )

    async def _read_sessions(self, group: asyncio.TaskGroup) -> None:
        try:
            while not self._stopped:
                event = await self._protocol.next_session_event()
                if isinstance(event, Disconnected):
                    if event.connection_id == self._connection_id:
                        self._reset_session(
                            SessionStatus(
                                "disconnected", event.connection_id, event.reason
                            )
                        )
                elif isinstance(event, Connected):
                    self._reset_session(
                        SessionStatus(
                            "restoring", event.connection_id, address=event.address
                        )
                    )
                    worker = group.create_task(
                        self._serve(event),
                        name=f"WaveLinkSession-{event.connection_id}",
                    )
                    self._workers.add(worker)
                    worker.add_done_callback(self._workers.discard)
                else:
                    self._reset_session(SessionStatus("failed", reason=event.reason))
        except MessagingStopped:
            pass
        finally:
            self._finish()

    async def _serve(self, connection: Connected) -> None:
        """Only this connection's worker restores settings and delivers its events."""
        connection_id = connection.connection_id
        if connection.result is not None:
            try:
                self._state = State(application_info_from_probe(connection))
            except ContractError as exc:
                _logger.warning("Invalid probe metadata: %s", exc)
                self._reset_session(
                    SessionStatus("disconnected", connection_id, str(exc))
                )
                return

        self._subscriptions.begin_session(revision_three=self._state.revision_three)
        results = []
        for method, params in self._subscriptions.restoration():
            if connection_id != self._connection_id:
                return
            try:
                await self._protocol.call(
                    DynamicMethod(method), params, expected_connection_id=connection_id
                )
            except ConnectionError as exc:
                if connection_id == self._connection_id:
                    self._reset_session(
                        SessionStatus(
                            "disconnected", connection_id, str(exc) or "Connection lost"
                        )
                    )
                return
            except (ContractError, RequestError, TimeoutError) as exc:
                results.append(restoration_result(params, exc))
                _logger.warning(
                    "Could not restore %s on connection %d: %s",
                    method,
                    connection_id,
                    exc,
                )
            else:
                results.append(restoration_result(params, None))
        if connection_id != self._connection_id:
            return
        self._sessions.publish(
            SessionStatus(
                "ready",
                connection_id,
                restoration=tuple(results),
                address=connection.address,
            )
        )
        self._changed.set()
        await self._read_notifications(connection_id)

    async def _call(
        self,
        method: str,
        params: JsonModel | JsonValue,
        timeout: float | None,
        expected_connection_id: int | None,
        response_info: ResponseInfo | None,
    ) -> MethodResult | JsonValue:
        self._check_open()
        connection_id = self._connection_id
        if connection_id is None or not self._sessions.current.is_ready:
            raise ConnectionError("Wave Link session is not ready")
        if expected_connection_id is not None:
            if type(expected_connection_id) is not int or expected_connection_id < 1:
                raise ValueError("expected_connection_id must be a positive integer")
            if expected_connection_id != connection_id:
                raise ConnectionError(
                    f"Expected connection {expected_connection_id}, "
                    f"active connection is {connection_id}"
                )

        # Validation, encoding and subscription recovery must see the same data
        # even if the caller mutates a nested value after create_task yields.
        if isinstance(params, (JsonModel, dict, list)):
            try:
                params = deepcopy(params)
            except (TypeError, RecursionError) as exc:
                raise ContractError(method, "params", str(exc)) from exc
        if self._state.revision_three:
            params = prepare_revision_three_call(method, params)
        call = asyncio.create_task(
            self._execute(connection_id, method, params, timeout, response_info)
        )
        self._calls.add(call)
        try:
            return await call
        except asyncio.CancelledError:
            caller = asyncio.current_task()
            if self._stopped and caller is not None and not caller.cancelling():
                raise RuntimeStopped from None
            raise
        finally:
            self._calls.discard(call)

    async def _execute(
        self,
        connection_id: int,
        method: str,
        params: JsonModel | JsonValue,
        timeout: float | None,
        response_info: ResponseInfo | None,
    ) -> MethodResult | JsonValue:
        if method in CACHED_READS:
            state = self._state
            info = response_info if response_info is not None else ResponseInfo()
            with state.pending_read(method) as order:
                result = await self._protocol.call(
                    DynamicMethod(method),
                    params,
                    timeout=timeout,
                    expected_connection_id=connection_id,
                    response_info=info,
                )
                if connection_id == self._connection_id:
                    received = info.received_at_ns
                    if received is None:
                        received = monotonic_ns()
                    state.record(method, result, order, received)
                return result

        call = self._protocol.call(
            DynamicMethod(method),
            params,
            timeout=timeout,
            expected_connection_id=connection_id,
            response_info=response_info,
        )
        # Commit before yielding to the caller. A Disconnected following this
        # response can already be waiting for the session reader.
        if isinstance(params, (SetPluginInfoParams, SubscriptionUpdate)):
            with self._subscriptions.pending_change(params) as order:
                result = await call
                if connection_id == self._connection_id:
                    self._subscriptions.remember(params, order)
                return result
        return await call

    async def _read_notifications(self, connection_id: int) -> None:
        while self._connection_id == connection_id:
            message = self._early_notification
            if message is None:
                try:
                    message = await self._protocol.next_notification()
                except MessagingStopped:
                    return
                except ContractError as exc:
                    raw = exc.notification
                    if raw is None:
                        raise
                    _logger.warning("Ignoring invalid typed notification: %s", exc)
                    message = ProtocolNotification(
                        raw.connection_id,
                        raw.method,
                        raw.params,
                        None,
                        received_at_ns=raw.received_at_ns,
                    )

            if self._connection_id != connection_id:
                return
            # Independent ports can deliver the first event of a later connection
            # before its Connected. Leave that single read for the next worker.
            if message.connection_id > connection_id:
                self._early_notification = message
                return
            self._early_notification = None
            if message.connection_id != connection_id:
                continue
            event = message.event
            if event is not None:
                event = self._state.apply(message.method, event, message.received_at_ns)
            await self._events.dispatch(message.method, event, message.params)
