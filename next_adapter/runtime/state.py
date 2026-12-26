"""One cache for successful reads and typed notifications on a connection."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, field, fields, replace
from itertools import count
from typing import TypeGuard, TypeVar, cast

from ..protocol import (
    JsonValue,
    MethodResult,
    RemoteMixer,
    Sound,
    SoundCategory,
    WaveLinkEvent,
    WindowMode,
)
from ..protocol.models import (
    ApplicationInfo,
    Channel,
    FocusedAppChanged,
    IdentifiedObject,
    InputDevice,
    LevelMeterChanged,
    MainOutput,
    Mix,
    OutputDevice,
    OutputDevices,
)

T = TypeVar("T", bound=IdentifiedObject)

# Only reads and notifications for the same collection supersede each other.
_READ_FOR_EVENT = {
    "channelsChanged": "getChannels",
    "channelChanged": "getChannels",
    "mixesChanged": "getMixes",
    "mixChanged": "getMixes",
    "inputDevicesChanged": "getInputDevices",
    "inputDeviceChanged": "getInputDevices",
    "outputDevicesChanged": "getOutputDevices",
    "outputDeviceChanged": "getOutputDevices",
    "remoteMixersChanged": "getRemoteMixers",
    "soundsChanged": "getSounds",
    "soundChanged": "getSounds",
    "soundCategoriesChanged": "getSoundCategories",
    "windowModeChanged": "getWindowMode",
}
CACHED_READS = frozenset((*_READ_FOR_EVENT.values(), "getApplicationInfo"))
Partial = Channel | Mix | InputDevice | OutputDevice | Sound


@dataclass(slots=True)
class _ReadHistory:
    """Track only patches that may need replay over an in-flight full read."""

    pending: int = 0
    committed: int = 0
    snapshot_ns: int = -1
    patches: deque[tuple[int, Partial]] = field(default_factory=deque)

    def remember(self, received_at_ns: int, event: Partial) -> None:
        if not self.pending:
            return
        # A stalled RPC must not retain an unbounded notification history.
        # Discard snapshots older than the last evicted patch.
        if len(self.patches) == 256:
            self.snapshot_ns, _ = self.patches.popleft()
        self.patches.append((received_at_ns, event))


@dataclass(frozen=True, slots=True)
class StateSnapshot:
    """Detached state in server order, with empty collections before the first read."""

    application_info: ApplicationInfo | None = None
    channels: tuple[Channel, ...] = ()
    mixes: tuple[Mix, ...] = ()
    input_devices: tuple[InputDevice, ...] = ()
    output_devices: tuple[OutputDevice, ...] = ()
    main_output: MainOutput | None = None
    focused_app: FocusedAppChanged | None = None
    level_meters: LevelMeterChanged | None = None
    remote_mixers: tuple[RemoteMixer, ...] = ()
    sounds: tuple[Sound, ...] = ()
    sound_categories: tuple[SoundCategory, ...] = ()
    window_mode: WindowMode | None = None


def _merge(existing: T, update: T) -> T:
    """Device notifications can include just one of several inputs or outputs."""
    merged = deepcopy(existing)
    for model_field in fields(update):
        name = model_field.name
        value = getattr(update, name)
        if value is None:
            continue
        if name == "extra":
            merged.extra.update(deepcopy(value))
        elif name in ("inputs", "outputs"):
            children = {item.id: item for item in getattr(merged, name) or ()}
            for child in value:
                old = children.get(child.id)
                children[child.id] = _merge(old, child) if old else deepcopy(child)
            setattr(merged, name, list(children.values()))
        else:
            setattr(merged, name, deepcopy(value))
    return merged


def _upsert(
    current: tuple[T, ...], update: T, merge: Callable[[T, T], T] = _merge
) -> tuple[tuple[T, ...], T]:
    for index, item in enumerate(current):
        if item.id == update.id:
            merged = merge(item, update)
            return current[:index] + (merged,) + current[index + 1 :], merged
    item = deepcopy(update)
    return current + (item,), item


def _is_remote(event: WaveLinkEvent) -> TypeGuard[Channel | Mix]:
    return isinstance(event, (Channel, Mix)) and event.id.startswith("remote:")


def _patch_remote(collections: Iterator[list[T]], event: T) -> T:
    """Only a remote mixer snapshot establishes which mixer owns an item."""
    for items in collections:
        for index, item in enumerate(items):
            if item.id == event.id:
                items[index] = _merge(item, event)
                return deepcopy(items[index])
    return event


class State:
    """Keep the internal models separate from mutable RPC and callback values."""

    def __init__(self, info: ApplicationInfo | None = None) -> None:
        # A metadata refresh must not change the wire format of an active session.
        self._revision = int(info.interface_revision) if info is not None else None
        self._data = StateSnapshot(application_info=info)
        self._reads = {method: _ReadHistory() for method in CACHED_READS}
        self._order = count(1)

    def snapshot(self) -> StateSnapshot:
        return deepcopy(self._data)

    @property
    def revision_three(self) -> bool:
        return self._revision == 3

    @contextmanager
    def pending_read(self, method: str) -> Iterator[int]:
        history = self._reads[method]
        history.pending += 1
        try:
            yield next(self._order)
        finally:
            history.pending -= 1
            if not history.pending:
                history.patches.clear()

    def record(
        self,
        method: str,
        value: MethodResult | JsonValue,
        order: int,
        received_at_ns: int,
    ) -> None:
        """A late response still goes to its caller but cannot roll back the cache."""
        history = self._reads[method]
        if order < history.committed:
            return
        history.committed = order
        if received_at_ns < history.snapshot_ns:
            return
        history.snapshot_ns = received_at_ns
        self._replace(method, value)
        # A notification from the other queue may have been processed first.
        # Replay only the newer patches, without dispatching callbacks twice.
        while history.patches and history.patches[0][0] <= received_at_ns:
            history.patches.popleft()
        for _, patch in history.patches:
            self._apply_patch(patch)

    def _replace(self, method: str, value: MethodResult | JsonValue) -> None:
        """A complete collection replaces the previous one, even when empty."""
        if method == "getChannels":
            channels = cast(list[Channel], value)
            self._data = replace(self._data, channels=tuple(deepcopy(channels)))
        elif method == "getMixes":
            mixes = cast(list[Mix], value)
            self._data = replace(self._data, mixes=tuple(deepcopy(mixes)))
        elif method == "getInputDevices":
            devices = cast(list[InputDevice], value)
            self._data = replace(self._data, input_devices=tuple(deepcopy(devices)))
        elif method == "getRemoteMixers":
            mixers = cast(list[RemoteMixer], value)
            self._data = replace(self._data, remote_mixers=tuple(deepcopy(mixers)))
        elif method == "getSounds":
            sounds = cast(list[Sound], value)
            self._data = replace(self._data, sounds=tuple(deepcopy(sounds)))
        elif method == "getSoundCategories":
            categories = cast(list[SoundCategory], value)
            self._data = replace(
                self._data, sound_categories=tuple(deepcopy(categories))
            )
        elif isinstance(value, WindowMode):
            self._data = replace(self._data, window_mode=deepcopy(value))
        elif isinstance(value, OutputDevices):
            self._data = replace(
                self._data,
                main_output=deepcopy(value.main_output),
                output_devices=tuple(deepcopy(value.output_devices)),
            )
        elif isinstance(value, ApplicationInfo):
            self._data = replace(self._data, application_info=deepcopy(value))

    def apply(
        self, method: str, event: WaveLinkEvent, received_at_ns: int
    ) -> WaveLinkEvent:
        """Commit a notification and return the value for typed handlers."""
        read = "getRemoteMixers" if _is_remote(event) else _READ_FOR_EVENT.get(method)
        if read is not None:
            history = self._reads[read]
            if received_at_ns < history.snapshot_ns:
                # Still deliver the historical event to its subscribers.
                return event
            if isinstance(event, Partial):
                history.remember(received_at_ns, event)
                return self._apply_patch(event)
            history.snapshot_ns = received_at_ns
            history.patches.clear()
            self._replace(read, event)
        elif isinstance(event, FocusedAppChanged):
            self._data = replace(self._data, focused_app=deepcopy(event))
        elif isinstance(event, LevelMeterChanged):
            self._data = replace(self._data, level_meters=deepcopy(event))
        return event

    def _apply_patch(self, event: Partial) -> Partial:
        if _is_remote(event):
            mixers = self._data.remote_mixers
            if isinstance(event, Channel):
                return _patch_remote((m.channels for m in mixers), event)
            return _patch_remote((m.mixes for m in mixers), event)
        if isinstance(event, Sound):
            sounds, sound = _upsert(self._data.sounds, event, Sound.merged_with)
            self._data = replace(self._data, sounds=sounds)
            return deepcopy(sound)
        if isinstance(event, Channel):
            channels, channel = _upsert(self._data.channels, event)
            self._data = replace(self._data, channels=channels)
            return deepcopy(channel)
        if isinstance(event, Mix):
            mixes, mix = _upsert(self._data.mixes, event)
            self._data = replace(self._data, mixes=mixes)
            return deepcopy(mix)
        if isinstance(event, InputDevice):
            inputs, device = _upsert(self._data.input_devices, event)
            self._data = replace(self._data, input_devices=inputs)
            return deepcopy(device)
        outputs, output = _upsert(self._data.output_devices, event)
        self._data = replace(self._data, output_devices=outputs)
        return deepcopy(output)
