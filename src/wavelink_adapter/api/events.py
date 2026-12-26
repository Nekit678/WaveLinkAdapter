"""Typed and raw local notifications over a Runtime port."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Literal, TypeAlias, TypeVar, overload

# EventHandler's recursive annotation resolves JsonValue in this module.
from ..protocol import JsonValue as JsonValue  # noqa: PLC0414
from ..protocol import WaveLinkEvent
from ..protocol.models import (
    Channel,
    CreateProfileRequested,
    FocusedAppChanged,
    InputDevice,
    LevelMeterChanged,
    Mix,
    OutputDevice,
    OutputDevices,
    RemoteMixer,
    Sound,
    SoundCategory,
    WindowMode,
)
from ..runtime import EventHandler, TypedEventHandler
from .errors import public_errors
from .session import SessionAPI

T = TypeVar("T")
_Handler: TypeAlias = Callable[[T], Awaitable[None] | None]


class EventsAPI(SessionAPI):
    """Register local handlers or open bounded event streams."""

    def on(self, method: str, handler: EventHandler) -> None:
        """Receive original notification parameters, including unknown events."""
        with public_errors():
            self._runtime.on(method, handler)

    def off(self, method: str, handler: EventHandler) -> bool:
        """Remove one raw registration and report whether it existed."""
        return self._runtime.off(method, handler)

    @overload
    def on_typed(
        self, method: Literal["channelChanged"], handler: _Handler[Channel]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["channelsChanged"], handler: _Handler[list[Channel]]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["mixChanged"], handler: _Handler[Mix]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["mixesChanged"], handler: _Handler[list[Mix]]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["inputDeviceChanged"], handler: _Handler[InputDevice]
    ) -> None: ...

    @overload
    def on_typed(
        self,
        method: Literal["inputDevicesChanged"],
        handler: _Handler[list[InputDevice]],
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["outputDeviceChanged"], handler: _Handler[OutputDevice]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["outputDevicesChanged"], handler: _Handler[OutputDevices]
    ) -> None: ...

    @overload
    def on_typed(
        self,
        method: Literal["remoteMixersChanged"],
        handler: _Handler[list[RemoteMixer]],
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["soundChanged"], handler: _Handler[Sound]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["soundsChanged"], handler: _Handler[list[Sound]]
    ) -> None: ...

    @overload
    def on_typed(
        self,
        method: Literal["soundCategoriesChanged"],
        handler: _Handler[list[SoundCategory]],
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["windowModeChanged"], handler: _Handler[WindowMode]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["levelMeterChanged"], handler: _Handler[LevelMeterChanged]
    ) -> None: ...

    @overload
    def on_typed(
        self, method: Literal["focusedAppChanged"], handler: _Handler[FocusedAppChanged]
    ) -> None: ...

    @overload
    def on_typed(
        self,
        method: Literal["createProfileRequested"],
        handler: _Handler[CreateProfileRequested],
    ) -> None: ...

    @overload
    def on_typed(self, method: str, handler: TypedEventHandler) -> None: ...

    def on_typed(
        self, method: str, handler: Callable[..., Awaitable[None] | None]
    ) -> None:
        """Receive validated events after Runtime has applied their state changes."""
        with public_errors():
            self._runtime.on_typed(method, handler)

    def off_typed(
        self, method: str, handler: Callable[..., Awaitable[None] | None]
    ) -> bool:
        """Remove one typed registration without disabling server notifications."""
        return self._runtime.off_typed(method, handler)

    @overload
    def stream_events(
        self, method: Literal["channelChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[Channel, None]: ...

    @overload
    def stream_events(
        self, method: Literal["channelsChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[list[Channel], None]: ...

    @overload
    def stream_events(
        self, method: Literal["mixChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[Mix, None]: ...

    @overload
    def stream_events(
        self, method: Literal["mixesChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[list[Mix], None]: ...

    @overload
    def stream_events(
        self, method: Literal["inputDeviceChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[InputDevice, None]: ...

    @overload
    def stream_events(
        self, method: Literal["inputDevicesChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[list[InputDevice], None]: ...

    @overload
    def stream_events(
        self, method: Literal["outputDeviceChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[OutputDevice, None]: ...

    @overload
    def stream_events(
        self, method: Literal["outputDevicesChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[OutputDevices, None]: ...

    @overload
    def stream_events(
        self, method: Literal["remoteMixersChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[list[RemoteMixer], None]: ...

    @overload
    def stream_events(
        self, method: Literal["soundChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[Sound, None]: ...

    @overload
    def stream_events(
        self, method: Literal["soundsChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[list[Sound], None]: ...

    @overload
    def stream_events(
        self, method: Literal["soundCategoriesChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[list[SoundCategory], None]: ...

    @overload
    def stream_events(
        self, method: Literal["windowModeChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[WindowMode, None]: ...

    @overload
    def stream_events(
        self, method: Literal["levelMeterChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[LevelMeterChanged, None]: ...

    @overload
    def stream_events(
        self, method: Literal["focusedAppChanged"], *, queue_size: int = 256
    ) -> AsyncGenerator[FocusedAppChanged, None]: ...

    @overload
    def stream_events(
        self, method: Literal["createProfileRequested"], *, queue_size: int = 256
    ) -> AsyncGenerator[CreateProfileRequested, None]: ...

    @overload
    def stream_events(
        self, method: str, *, queue_size: int = 256
    ) -> AsyncGenerator[WaveLinkEvent, None]: ...

    def stream_events(
        self, method: str, *, queue_size: int = 256
    ) -> AsyncGenerator[WaveLinkEvent, None]:
        """Open a local stream. Closing it does not change server subscriptions."""
        return self._runtime.stream_events(method, queue_size=queue_size)

    def stream_level_meters(
        self, *, queue_size: int = 256
    ) -> AsyncGenerator[LevelMeterChanged, None]:
        """Yield samples for enabled level meters."""
        return self.stream_events("levelMeterChanged", queue_size=queue_size)

    def stream_focused_app_changes(
        self, *, queue_size: int = 256
    ) -> AsyncGenerator[FocusedAppChanged, None]:
        """Yield changes to the focused application."""
        return self.stream_events("focusedAppChanged", queue_size=queue_size)

    def stream_input_device_changes(
        self, *, queue_size: int = 256
    ) -> AsyncGenerator[InputDevice, None]:
        """Yield input devices after merging partial updates."""
        return self.stream_events("inputDeviceChanged", queue_size=queue_size)
