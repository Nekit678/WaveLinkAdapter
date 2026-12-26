"""Public Wave Link operations, models, event handlers and exceptions.

Use the API returned by WaveLinkAdapter::

    from wavelink_adapter import WaveLinkAdapter

    async with WaveLinkAdapter() as api:
        api.on_typed("channelChanged", print)
        session = await api.wait_until_ready(timeout=5)
        for failure in session.failures:
            print(failure.operation, failure.target_id, failure.error)
        channels = await api.get_channels()
        snapshot = api.snapshot

For a long-lived application, stream_sessions() reports the current session
and subsequent transitions. Refresh the required collections on each new
ready connection. Each ready status includes its own restoration report.

Named operations return typed models. For dynamic method names, call() uses
the same contracts. Only unregistered methods take and return plain JSON.
Server subscriptions and local event listeners have independent lifetimes.
"""

from typing import TypeAlias

from ..protocol import (
    AddToChannelParams,
    CommandResult,
    JsonValue,
    MethodResult,
    RemoteMixer,
    SetPluginInfoParams,
    Sound,
    SoundCategory,
    SoundImage,
    TriggerRandomSoundParams,
    TriggerRandomSoundResult,
    TriggerSoundParams,
    WaveLinkEvent,
    WindowMode,
    WindowModeSettings,
)
from ..protocol.models import (
    Application,
    ApplicationInfo,
    Channel,
    ChannelMix,
    ChannelMixUpdate,
    ChannelUpdate,
    CreateProfileRequested,
    Effect,
    EffectUpdate,
    FocusedAppChanged,
    FocusedAppChannel,
    FocusedAppSubscription,
    IdentifiedObject,
    ImageInfo,
    Input,
    InputDevice,
    InputDeviceUpdate,
    InputUpdate,
    JsonModel,
    LevelMeterChanged,
    LevelMeterSubscription,
    LevelMeterType,
    LevelValue,
    MainOutput,
    MeterEntry,
    Mix,
    MixUpdate,
    Output,
    OutputDevice,
    OutputDevices,
    OutputDeviceUpdate,
    OutputDeviceUpdateParams,
    OutputDeviceUpdateResult,
    OutputUpdate,
    PluginInfoResult,
    SetOutputDeviceParams,
    SubscriptionUpdate,
    WaveLinkSchemaError,
)
from ..runtime import (
    EventHandler,
    RestorationResult,
    SessionStatus,
    StateSnapshot,
    TypedEventHandler,
)
from .errors import (
    WaveLinkDisconnectedError,
    WaveLinkProtocolError,
    WaveLinkRpcError,
    WaveLinkSendError,
    WaveLinkTimeoutError,
)
from .layer import WaveLinkAPI
from .validation import normalized_level as clamp01

JsonScalar: TypeAlias = str | int | float | bool | None

__all__ = [
    "AddToChannelParams",
    "Application",
    "ApplicationInfo",
    "Channel",
    "ChannelMix",
    "ChannelMixUpdate",
    "ChannelUpdate",
    "CommandResult",
    "CreateProfileRequested",
    "Effect",
    "EffectUpdate",
    "EventHandler",
    "FocusedAppChanged",
    "FocusedAppChannel",
    "FocusedAppSubscription",
    "IdentifiedObject",
    "ImageInfo",
    "Input",
    "InputDevice",
    "InputDeviceUpdate",
    "InputUpdate",
    "JsonModel",
    "JsonScalar",
    "JsonValue",
    "LevelMeterChanged",
    "LevelMeterSubscription",
    "LevelMeterType",
    "LevelValue",
    "MainOutput",
    "MeterEntry",
    "MethodResult",
    "Mix",
    "MixUpdate",
    "Output",
    "OutputDevice",
    "OutputDevices",
    "OutputDeviceUpdate",
    "OutputDeviceUpdateParams",
    "OutputDeviceUpdateResult",
    "OutputUpdate",
    "PluginInfoResult",
    "RemoteMixer",
    "RestorationResult",
    "SessionStatus",
    "SetOutputDeviceParams",
    "SetPluginInfoParams",
    "Sound",
    "SoundCategory",
    "SoundImage",
    "StateSnapshot",
    "SubscriptionUpdate",
    "TriggerRandomSoundParams",
    "TriggerRandomSoundResult",
    "TriggerSoundParams",
    "TypedEventHandler",
    "WaveLinkAPI",
    "WaveLinkDisconnectedError",
    "WaveLinkEvent",
    "WaveLinkProtocolError",
    "WaveLinkRpcError",
    "WaveLinkSchemaError",
    "WaveLinkSendError",
    "WaveLinkTimeoutError",
    "WindowMode",
    "WindowModeSettings",
    "clamp01",
]
