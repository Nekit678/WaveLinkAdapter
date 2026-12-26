"""Stateless, typed Wave Link calls and events for Runtime."""

from __future__ import annotations

from dataclasses import dataclass, field
from time import monotonic_ns
from typing import Literal, NewType, cast, overload
from typing import Protocol as TypingProtocol

from wavelink_adapter.models import (
    ApplicationInfo,
    Channel,
    ChannelUpdate,
    InputDevice,
    InputDeviceUpdate,
    JsonModel,
    Mix,
    MixUpdate,
    OutputDevices,
    OutputDeviceUpdateParams,
    OutputDeviceUpdateResult,
    PluginInfoResult,
    SubscriptionUpdate,
    WaveLinkSchemaError,
)

from ..messaging import (
    Connected,
    JsonValue,
    MessagingPort,
    Notification,
    ResponseInfo,
    SessionEvent,
)
from .contracts import (
    GET_APPLICATION_INFO,
    METHOD_REGISTRY,
    AddToChannelParams,
    MethodResult,
    SetPluginInfoParams,
    WaveLinkEvent,
    decode_notification,
    revision_three_params,
)
from .models import (
    CommandResult,
    RemoteMixer,
    Sound,
    SoundCategory,
    TriggerRandomSoundParams,
    TriggerRandomSoundResult,
    TriggerSoundParams,
    WindowMode,
)


class ContractError(ValueError):
    """A Wave Link payload failed validation. Messaging errors pass through."""

    def __init__(
        self,
        method: str,
        part: Literal["params", "result"],
        reason: str,
        *,
        notification: Notification | None = None,
    ) -> None:
        self.method = method
        self.part = part
        self.notification = notification
        super().__init__(f"{method} {part}: {reason}")


@dataclass(frozen=True, slots=True)
class ProtocolNotification:
    """Original notification data and the partial model for a known event."""

    connection_id: int
    method: str
    params: JsonValue
    event: WaveLinkEvent | None
    received_at_ns: int = field(
        default_factory=monotonic_ns, compare=False, kw_only=True
    )


# A plain str overload would also accept malformed calls to known methods.
DynamicMethod = NewType("DynamicMethod", str)


class WaveLinkCalls(TypingProtocol):
    """Typed Wave Link operations shared by the Protocol and Runtime ports."""

    @overload
    async def call(
        self,
        method: Literal["getApplicationInfo"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> ApplicationInfo: ...

    @overload
    async def call(
        self,
        method: Literal["getChannels"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> list[Channel]: ...

    @overload
    async def call(
        self,
        method: Literal["getMixes"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> list[Mix]: ...

    @overload
    async def call(
        self,
        method: Literal["getInputDevices"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> list[InputDevice]: ...

    @overload
    async def call(
        self,
        method: Literal["getOutputDevices"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> OutputDevices: ...

    @overload
    async def call(
        self,
        method: Literal["getRemoteMixers"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> list[RemoteMixer]: ...

    @overload
    async def call(
        self,
        method: Literal["getSounds"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> list[Sound]: ...

    @overload
    async def call(
        self,
        method: Literal["getSoundCategories"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> list[SoundCategory]: ...

    @overload
    async def call(
        self,
        method: Literal["getWindowMode"],
        params: None = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> WindowMode: ...

    @overload
    async def call(
        self,
        method: Literal["triggerSound"],
        params: TriggerSoundParams,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> CommandResult: ...

    @overload
    async def call(
        self,
        method: Literal["triggerRandomSound"],
        params: TriggerRandomSoundParams,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> TriggerRandomSoundResult: ...

    @overload
    async def call(
        self,
        method: Literal["setWindowMode"],
        params: WindowMode,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> CommandResult: ...

    @overload
    async def call(
        self,
        method: Literal["setPluginInfo"],
        params: SetPluginInfoParams,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> PluginInfoResult: ...

    @overload
    async def call(
        self,
        method: Literal["setInputDevice"],
        params: InputDeviceUpdate,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> InputDeviceUpdate: ...

    @overload
    async def call(
        self,
        method: Literal["setOutputDevice"],
        params: OutputDeviceUpdateParams,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> OutputDeviceUpdateResult: ...

    @overload
    async def call(
        self,
        method: Literal["setChannel"],
        params: ChannelUpdate,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> ChannelUpdate: ...

    @overload
    async def call(
        self,
        method: Literal["setMix"],
        params: MixUpdate,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> MixUpdate: ...

    @overload
    async def call(
        self,
        method: Literal["addToChannel"],
        params: AddToChannelParams,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> Channel: ...

    @overload
    async def call(
        self,
        method: Literal["setSubscription"],
        params: SubscriptionUpdate,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> SubscriptionUpdate: ...

    @overload
    async def call(
        self,
        method: DynamicMethod,
        params: JsonModel | JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> MethodResult | JsonValue: ...

    # Keep an async signature for consumers that inspect or mock the port.
    async def call(
        self,
        method: str,
        params: JsonModel | JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> MethodResult | JsonValue: ...


class ProtocolPort(WaveLinkCalls, TypingProtocol):
    """Typed RPC calls and event reads available to Runtime."""

    async def next_notification(self) -> ProtocolNotification: ...

    async def next_session_event(self) -> SessionEvent: ...


def _decode_result(method: str, result: JsonValue, params: JsonValue) -> MethodResult:
    try:
        return METHOD_REGISTRY[method].decode_result(result, params)
    except (WaveLinkSchemaError, OverflowError, RecursionError) as exc:
        raise ContractError(method, "result", str(exc)) from exc


def application_info_from_probe(connection: Connected) -> ApplicationInfo:
    """Decode the probe as a getApplicationInfo result without a second RPC."""
    info = _decode_result(GET_APPLICATION_INFO, connection.result, None)
    assert isinstance(info, ApplicationInfo)
    return info


def prepare_revision_three_call(
    method: str, params: JsonModel | JsonValue
) -> JsonModel | JsonValue:
    """Prepare an update for a revision 3 session without changing caller data."""
    try:
        return revision_three_params(method, params)
    except (WaveLinkSchemaError, OverflowError, RecursionError) as exc:
        raise ContractError(method, "params", str(exc)) from exc


@dataclass(frozen=True)
class _ProtocolPort:
    """Only these three methods are exposed to Runtime."""

    __slots__ = ("_messaging",)
    _messaging: MessagingPort

    async def call(
        self,
        method: str,
        params: JsonModel | JsonValue = None,
        *,
        timeout: float | None = None,
        expected_connection_id: int | None = None,
        response_info: ResponseInfo | None = None,
    ) -> MethodResult | JsonValue:
        """Validate one registered operation or pass through an unregistered JSON call."""
        contract = METHOD_REGISTRY.get(method)
        if contract is None:
            if isinstance(params, JsonModel):
                raise ContractError(
                    method, "params", "unregistered methods require JSON"
                )
            payload = params
        else:
            try:
                payload = contract.encode_params(params)
            except (WaveLinkSchemaError, OverflowError, RecursionError) as exc:
                raise ContractError(method, "params", str(exc)) from exc

        if response_info is not None:
            result = await self._messaging.call(
                method,
                payload,
                timeout=timeout,
                expected_connection_id=expected_connection_id,
                response_info=response_info,
            )
        elif expected_connection_id is None:
            result = await self._messaging.call(method, payload, timeout=timeout)
        else:
            result = await self._messaging.call(
                method,
                payload,
                timeout=timeout,
                expected_connection_id=expected_connection_id,
            )
        if contract is None:
            return result
        return _decode_result(method, result, payload)

    async def next_notification(self) -> ProtocolNotification:
        """Read one notification, retaining raw data even on a contract error."""
        raw = await self._messaging.next_notification()
        try:
            event = decode_notification(raw.method, raw.params)
        except (WaveLinkSchemaError, OverflowError, RecursionError) as exc:
            raise ContractError(
                raw.method, "params", str(exc), notification=raw
            ) from exc
        return ProtocolNotification(
            raw.connection_id,
            raw.method,
            raw.params,
            event,
            received_at_ns=raw.received_at_ns,
        )

    async def next_session_event(self) -> SessionEvent:
        """Relay the original connection transition and probe data to Runtime."""
        return await self._messaging.next_session_event()


class Protocol:
    """Use one Messaging port across all connections, without owning its lifecycle."""

    def __init__(self, messaging: MessagingPort) -> None:
        # The registry determines the result type from the method at runtime.
        self._port = cast(ProtocolPort, _ProtocolPort(messaging))
        self.call = self._port.call
        self.next_notification = self._port.next_notification
        self.next_session_event = self._port.next_session_event

    @property
    def port(self) -> ProtocolPort:
        """Return the same Runtime-facing port across reconnects."""
        return self._port
