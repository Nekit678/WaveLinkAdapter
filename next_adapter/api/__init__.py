"""Async Wave Link API for applications using the development adapter.

Pass the port of a started Runtime to WaveLinkAPI::

    api = WaveLinkAPI(runtime.port)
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
    "ImageInfo",
    "Input",
    "InputDevice",
    "InputDeviceUpdate",
    "InputUpdate",
    "JsonModel",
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
]
