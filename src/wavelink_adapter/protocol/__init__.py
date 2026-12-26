"""Typed Wave Link calls and notifications over a Messaging port.

Use the protocol models with a connected port, for example::

    from wavelink_adapter.protocol.models import ChannelUpdate
    from wavelink_adapter.protocol import Connected, Protocol, ProtocolPort

    protocol = Protocol(messaging.port)
    port: ProtocolPort = protocol.port
    event = await port.next_session_event()
    if isinstance(event, Connected):
        connection_id = event.connection_id
        channels = await port.call("getChannels", expected_connection_id=connection_id)
        update = ChannelUpdate(id="mic", is_muted=True)
        result = await port.call("setChannel", update, expected_connection_id=connection_id)

Use DynamicMethod(name) for a name supplied at runtime. Registered methods still
validate their payloads. Unknown methods and notifications keep their JSON values.

The registry covers the Windows Wave Link 3.5.0.5259 interface (revision 3).
With a ready Runtime port, read Soundboard, Wave Cast and the window layout::

    sounds = await port.call("getSounds")
    categories = await port.call("getSoundCategories")
    mixers = await port.call("getRemoteMixers")
    mode = await port.call("getWindowMode")

Use TriggerSoundParams, TriggerRandomSoundParams and WindowMode for triggerSound,
triggerRandomSound and setWindowMode. Only triggerRandomSound returns a sound ID.
Use remote channel and mix IDs unchanged in setChannel, setMix and setSubscription.
Runtime keeps remote changes separate from local channels and mixes.

For revision 3, Runtime wraps direct setOutputDevice updates and converts
setChannel mixId references to id. When calling Protocol directly, supply
SetOutputDeviceParams and ChannelMixUpdate(id=...) from wavelink_adapter.protocol.models.
Device models expose gain.unit, mic_pc_mix.step_size and output.supports_mute.
"""

from ..messaging import (
    Connected,
    ConnectionFailed,
    Disconnected,
    JsonValue,
    MessagingStopped,
    ResponseInfo,
    SessionEvent,
)
from .contracts import (
    METHOD_REGISTRY,
    NOTIFICATION_REGISTRY,
    AddToChannelParams,
    MethodContract,
    MethodResult,
    SetPluginInfoParams,
    WaveLinkEvent,
    decode_params,
    encode_result,
)
from .layer import (
    ContractError,
    DynamicMethod,
    Protocol,
    ProtocolNotification,
    ProtocolPort,
    WaveLinkCalls,
    application_info_from_probe,
    prepare_revision_three_call,
)
from .models import (
    CommandResult,
    RemoteMixer,
    Sound,
    SoundCategory,
    SoundImage,
    TriggerRandomSoundParams,
    TriggerRandomSoundResult,
    TriggerSoundParams,
    WindowMode,
    WindowModeSettings,
)

__all__ = [
    "METHOD_REGISTRY",
    "NOTIFICATION_REGISTRY",
    "AddToChannelParams",
    "CommandResult",
    "Connected",
    "ConnectionFailed",
    "ContractError",
    "Disconnected",
    "DynamicMethod",
    "JsonValue",
    "MessagingStopped",
    "MethodContract",
    "MethodResult",
    "Protocol",
    "ProtocolNotification",
    "ProtocolPort",
    "RemoteMixer",
    "ResponseInfo",
    "SessionEvent",
    "SetPluginInfoParams",
    "Sound",
    "SoundCategory",
    "SoundImage",
    "TriggerRandomSoundParams",
    "TriggerRandomSoundResult",
    "TriggerSoundParams",
    "WaveLinkCalls",
    "WaveLinkEvent",
    "WindowMode",
    "WindowModeSettings",
    "application_info_from_probe",
    "decode_params",
    "encode_result",
    "prepare_revision_three_call",
]
