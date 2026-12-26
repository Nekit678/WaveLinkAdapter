"""Immutable application session transitions and per-connection restoration results."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Literal

from ..protocol import SetPluginInfoParams
from ..protocol.models import LevelMeterType, SubscriptionUpdate
from ..rpc_errors import RpcError

_logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RestorationResult:
    """Outcome of one plugin or subscription request during session recovery."""

    operation: Literal["setPluginInfo", "focusedAppChanged", "levelMeterChanged"]
    meter_type: LevelMeterType | None = None
    target_id: str | None = None
    sub_id: str | None = None
    error: str | None = None
    code: int | None = None


def restoration_result(
    params: SetPluginInfoParams | SubscriptionUpdate, failure: Exception | None
) -> RestorationResult:
    # Do not keep mutable parameters, exception tracebacks or server data in streams.
    error = None
    code = None
    if isinstance(failure, RpcError):
        code = failure.code
        error = failure.message
    elif failure is not None:
        error = str(failure) or type(failure).__name__

    if isinstance(params, SetPluginInfoParams):
        return RestorationResult("setPluginInfo", error=error, code=code)
    meter = params.level_meter_changed
    if meter is None:
        return RestorationResult("focusedAppChanged", error=error, code=code)
    return RestorationResult(
        "levelMeterChanged", meter.type, meter.id, meter.sub_id, error, code
    )


@dataclass(frozen=True, slots=True)
class SessionStatus:
    """A session transition. A ready connection can have failed recovery steps.

    The verified WebSocket address is available while restoring and ready.
    """

    phase: Literal["disconnected", "failed", "restoring", "ready", "stopped"]
    connection_id: int | None = None
    reason: str | None = None
    restoration: tuple[RestorationResult, ...] = ()
    address: str | None = None

    @property
    def is_ready(self) -> bool:
        """Whether ordinary calls can run on this connection."""
        return self.phase == "ready"

    @property
    def failures(self) -> tuple[RestorationResult, ...]:
        """Failed steps from this connection's initial restoration, in request order."""
        return tuple(step for step in self.restoration if step.error is not None)


class SessionMonitor:
    """Publish to each observer without blocking the connection reader."""

    def __init__(self) -> None:
        self.current = SessionStatus("disconnected")
        self._streams: set[asyncio.Queue[SessionStatus]] = set()

    def publish(self, status: SessionStatus) -> None:
        self.current = status
        for queue in self._streams:
            if queue.full():
                # Do not strand a slow observer offline after a successful reconnect.
                queue.get_nowait()
                queue.task_done()
                _logger.warning("Dropping oldest queued Wave Link session transition")
            queue.put_nowait(status)
        if status.phase == "stopped":
            self._streams.clear()

    async def stream(self, queue_size: int) -> AsyncGenerator[SessionStatus, None]:
        if type(queue_size) is not int or queue_size < 1:
            raise ValueError("queue_size must be a positive integer")
        queue: asyncio.Queue[SessionStatus] = asyncio.Queue(queue_size)
        self._streams.add(queue)
        try:
            status = self.current
            while True:
                yield status
                if status.phase == "stopped":
                    break
                status = await queue.get()
                queue.task_done()
        finally:
            self._streams.discard(queue)
