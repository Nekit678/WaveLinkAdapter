"""Typed Wave Link calls and notifications over a Messaging port.

Use the installed project's models with a connected port, for example::

    from wavelink_adapter.models import ChannelUpdate
    from next_adapter.protocol import Connected, Protocol, ProtocolPort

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
)
from .layer import (
    ContractError,
    DynamicMethod,
    Protocol,
    ProtocolNotification,
    ProtocolPort,
    WaveLinkCalls,
    application_info_from_probe,
)

__all__ = [
    "METHOD_REGISTRY",
    "NOTIFICATION_REGISTRY",
    "AddToChannelParams",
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
    "ResponseInfo",
    "SessionEvent",
    "SetPluginInfoParams",
    "WaveLinkCalls",
    "WaveLinkEvent",
    "application_info_from_probe",
]
