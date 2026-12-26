"""Wave Link method and notification contracts over decoded JSON values."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Final, Generic, TypeAlias, TypeVar

from ..messaging import JsonValue
from .models import (
    ApplicationInfo,
    Channel,
    ChannelUpdate,
    CommandResult,
    CreateProfileRequested,
    EffectUpdate,
    FocusedAppChanged,
    InputDevice,
    InputDeviceUpdate,
    JsonModel,
    LevelMeterChanged,
    MainOutput,
    Mix,
    MixUpdate,
    OutputDevice,
    OutputDevices,
    OutputDeviceUpdate,
    OutputDeviceUpdateResult,
    PluginInfoResult,
    RemoteMixer,
    SetOutputDeviceParams,
    Sound,
    SoundCategory,
    SubscriptionUpdate,
    TriggerRandomSoundParams,
    TriggerRandomSoundResult,
    TriggerSoundParams,
    WaveLinkSchemaError,
    WindowMode,
)

JsonObject: TypeAlias = dict[str, JsonValue]
ModelT = TypeVar("ModelT", bound=JsonModel)
ModelList: TypeAlias = (
    list[Channel]
    | list[InputDevice]
    | list[Mix]
    | list[RemoteMixer]
    | list[Sound]
    | list[SoundCategory]
)
MethodResult: TypeAlias = JsonModel | ModelList
WaveLinkEvent: TypeAlias = (
    Channel
    | InputDevice
    | OutputDevice
    | OutputDevices
    | Mix
    | LevelMeterChanged
    | FocusedAppChanged
    | CreateProfileRequested
    | Sound
    | WindowMode
    | ModelList
)
NotificationDecoder: TypeAlias = Callable[[JsonObject], WaveLinkEvent]


@dataclass(slots=True)
class SetPluginInfoParams(JsonModel):
    """Device families reported to Wave Link by setPluginInfo."""

    connected_devices: list[str] = field(metadata={"json_name": "connectedDevices"})


@dataclass(slots=True)
class AddToChannelParams(JsonModel):
    """Application and destination channel for addToChannel."""

    app_id: str = field(metadata={"json_name": "appId"})
    channel_id: str = field(metadata={"json_name": "channelId"})


def _object(value: JsonValue, path: str = "value") -> JsonObject:
    if not isinstance(value, dict):
        raise WaveLinkSchemaError(
            f"{path} must be an object, got {type(value).__name__}"
        )
    return value


@dataclass(frozen=True, slots=True)
class _Collection(Generic[ModelT]):
    """Keep the wire key available when encoding even an empty result."""

    key: str
    model: type[ModelT]
    check: Callable[[ModelT, str], None] | None = None

    def __call__(self, data: JsonObject) -> list[ModelT]:
        items = data.get(self.key)
        if not isinstance(items, list):
            raise WaveLinkSchemaError(f"{self.key} must be a list")
        result = []
        for index, item in enumerate(items):
            path = f"{self.key}[{index}]"
            entry = self.model.from_dict(_object(item, path), path=path)
            if self.check is not None:
                self.check(entry, f"{path}.")
            result.append(entry)
        return result


def _output_key(data: JsonObject) -> str | None:
    if "mainOutput" in data or "outputDevice" in data:
        return None
    if "outputDeviceId" in data or "outputId" in data:
        return "mainOutput"
    return "outputDevice"


def _output_update(data: JsonObject) -> OutputDeviceUpdateResult:
    key = _output_key(data)
    if key is None:
        return SetOutputDeviceParams.from_dict(data)
    if key == "mainOutput":
        return MainOutput.from_dict(data)
    return OutputDeviceUpdate.from_dict(data)


def _match(requested: JsonValue, received: JsonValue, path: str) -> None:
    if requested != received:
        raise WaveLinkSchemaError(f"{path} does not match the request")


def _match_fields(
    params: JsonObject, result: JsonObject, key: str, *fields: str
) -> None:
    if key in params:
        requested = _object(params[key], key)
        received = _object(result.get(key), key)
        for name in fields:
            _match(requested.get(name), received.get(name), f"{key}.{name}")


def _check_items(params: JsonObject, result: JsonObject, key: str) -> None:
    """Allow partial replies, reordered items and additional device state."""
    sent = params.get(key)
    received = result.get(key)
    if not isinstance(sent, list) or not isinstance(received, list):
        return

    def identifier(item: JsonObject) -> str:
        value = item.get("id")
        if key == "mixes" and value is None:
            value = item.get("mixId")
        if not isinstance(value, str):
            raise WaveLinkSchemaError(f"invalid {key} identifier")
        return value

    items = [_object(entry, key) for entry in received]
    by_id = {identifier(item): item for item in items}
    for index, entry in enumerate(sent):
        requested = _object(entry, key)
        matched = by_id.get(identifier(requested))
        if matched is None:
            raise WaveLinkSchemaError(f"no matching target for {key}[{index}].id")
        if key == "inputs":
            _check_items(requested, matched, "effects")
            _check_items(requested, matched, "dspEffects")


def _check_subscription(params: JsonObject, result: JsonObject) -> None:
    for key in params:
        if key not in result:
            raise WaveLinkSchemaError(f"missing requested subscription {key}")
    _match_fields(params, result, "focusedAppChanged", "isEnabled")
    _match_fields(
        params, result, "levelMeterChanged", "type", "id", "subId", "isEnabled"
    )


def _output_envelope(data: JsonObject) -> JsonObject:
    # Wave Link may reply in a different supported shape than the request.
    key = _output_key(data)
    return data if key is None else {key: data}


def _check_output(params: JsonObject, result: JsonObject) -> None:
    params = _output_envelope(params)
    result = _output_envelope(result)
    _match_fields(params, result, "mainOutput", "outputDeviceId", "outputId")
    if "outputDevice" in params:
        requested = _object(params["outputDevice"], "outputDevice")
        received = _object(result.get("outputDevice"), "outputDevice")
        _match(requested.get("id"), received.get("id"), "outputDevice.id")
        _check_items(requested, received, "outputs")


def _check_id(params: JsonObject, result: JsonObject) -> None:
    _match(params.get("id"), result.get("id"), "id")


def _check_channel(params: JsonObject, result: JsonObject) -> None:
    _check_id(params, result)
    _check_items(params, result, "mixes")
    _check_items(params, result, "effects")


def _check_input(params: JsonObject, result: JsonObject) -> None:
    _check_id(params, result)
    _check_items(params, result, "inputs")


def _check_channel_assignment(params: JsonObject, result: JsonObject) -> None:
    _match(params.get("channelId"), result.get("id"), "id")


def revision_three_params(
    method: str, params: JsonModel | JsonValue
) -> JsonModel | JsonValue:
    """Translate legacy update shapes for a session that advertised revision 3."""
    if method == "setOutputDevice":
        if isinstance(params, MainOutput):
            return SetOutputDeviceParams(main_output=params)
        if isinstance(params, OutputDeviceUpdate):
            params = SetOutputDeviceParams(output_device=params)
        if isinstance(params, SetOutputDeviceParams):
            device = params.to_dict().get("outputDevice")
            if isinstance(device, dict) and not isinstance(device.get("outputs"), list):
                raise WaveLinkSchemaError("missing required field outputDevice.outputs")
    elif method == "setChannel" and isinstance(params, ChannelUpdate):
        channel = ChannelUpdate.from_dict(params.to_dict())
        for mix in channel.mixes or ():
            if mix.mix_id is not None:
                mix.id, mix.mix_id = mix.mix_id, None
        _check_effects(channel.effects, "effects")
        return channel
    elif method == "setInputDevice" and isinstance(params, InputDeviceUpdate):
        update = InputDeviceUpdate.from_dict(params.to_dict())
        for index, item in enumerate(update.inputs):
            _check_effects(item.effects, f"inputs[{index}].effects")
            _check_effects(item.dsp_effects, f"inputs[{index}].dspEffects")
        return update
    return params


def _check_effects(effects: list[EffectUpdate] | None, path: str) -> None:
    for index, effect in enumerate(effects or ()):
        if effect.is_enabled is None:
            raise WaveLinkSchemaError(
                f"missing required field {path}[{index}].isEnabled"
            )


@dataclass(frozen=True, slots=True)
class MethodContract:
    """A result decoder and the accepted request models, empty for null params."""

    _decode: Callable[[JsonObject], MethodResult]
    parameter_types: tuple[type[JsonModel], ...] = ()
    _check_result: Callable[[JsonObject, JsonObject], None] | None = None

    def encode_params(self, params: JsonModel | JsonValue) -> JsonObject | None:
        """Validate the request and produce a detached JSON payload."""
        if not self.parameter_types:
            if params is not None:
                raise WaveLinkSchemaError("expected null")
            return None
        for model in self.parameter_types:
            if isinstance(params, model):
                payload = params.to_dict()
                # Check the final wire shape even for subclasses with custom encoders.
                model.from_dict(payload)
                return payload
        expected = " or ".join(model.__name__ for model in self.parameter_types)
        raise WaveLinkSchemaError(f"expected {expected}, got {type(params).__name__}")

    def decode_result(self, result: JsonValue, params: JsonValue) -> MethodResult:
        """Decode a successful result against the parameters sent for this call."""
        data = _object(result)
        model = self._decode(data)
        if self._check_result is not None:
            self._check_result(_object(params, "params"), data)
        return model


GET_APPLICATION_INFO: Final = "getApplicationInfo"


def validate_application(result: JsonValue) -> None:
    """Apply the same metadata contract to the probe and subsequent reads."""
    ApplicationInfo.from_dict(_object(result))


def _check_sound(sound: Sound, path: str) -> None:
    # Only soundChanged can be a patch. A full board always includes categoryId,
    # even when the sound has no category.
    if sound.friendly_name is None:
        raise WaveLinkSchemaError(f"{path}friendlyName must be a string")
    if not sound.has_category_id:
        raise WaveLinkSchemaError(f"missing required field {path}categoryId")
    if sound.is_playing is None:
        raise WaveLinkSchemaError(f"{path}isPlaying must be a boolean")


_channels = _Collection("channels", Channel)
_mixes = _Collection("mixes", Mix)
_input_devices = _Collection("inputDevices", InputDevice)
_remote_mixers = _Collection("remoteMixers", RemoteMixer)
_sounds = _Collection("sounds", Sound, _check_sound)
_sound_categories = _Collection("categories", SoundCategory)

METHOD_REGISTRY: Mapping[str, MethodContract] = MappingProxyType(
    {
        GET_APPLICATION_INFO: MethodContract(ApplicationInfo.from_dict),
        "getChannels": MethodContract(_channels),
        "getMixes": MethodContract(_mixes),
        "getInputDevices": MethodContract(_input_devices),
        "getOutputDevices": MethodContract(OutputDevices.from_dict),
        "getRemoteMixers": MethodContract(_remote_mixers),
        "getSounds": MethodContract(_sounds),
        "getSoundCategories": MethodContract(_sound_categories),
        "getWindowMode": MethodContract(WindowMode.from_dict),
        "triggerSound": MethodContract(CommandResult.from_dict, (TriggerSoundParams,)),
        "triggerRandomSound": MethodContract(
            TriggerRandomSoundResult.from_dict, (TriggerRandomSoundParams,)
        ),
        "setWindowMode": MethodContract(CommandResult.from_dict, (WindowMode,)),
        "setPluginInfo": MethodContract(
            PluginInfoResult.from_dict, (SetPluginInfoParams,)
        ),
        "setChannel": MethodContract(
            ChannelUpdate.from_dict, (ChannelUpdate,), _check_channel
        ),
        "setMix": MethodContract(MixUpdate.from_dict, (MixUpdate,), _check_id),
        "setInputDevice": MethodContract(
            InputDeviceUpdate.from_dict, (InputDeviceUpdate,), _check_input
        ),
        "setOutputDevice": MethodContract(
            _output_update,
            (SetOutputDeviceParams, MainOutput, OutputDeviceUpdate),
            _check_output,
        ),
        "addToChannel": MethodContract(
            Channel.from_dict, (AddToChannelParams,), _check_channel_assignment
        ),
        "setSubscription": MethodContract(
            SubscriptionUpdate.from_dict, (SubscriptionUpdate,), _check_subscription
        ),
    }
)

NOTIFICATION_REGISTRY: Mapping[str, NotificationDecoder] = MappingProxyType(
    {
        "channelsChanged": _channels,
        "channelChanged": Channel.from_dict,
        "mixesChanged": _mixes,
        "mixChanged": Mix.from_dict,
        "inputDevicesChanged": _input_devices,
        "inputDeviceChanged": InputDevice.from_dict,
        "outputDevicesChanged": OutputDevices.from_dict,
        "outputDeviceChanged": OutputDevice.from_dict,
        "remoteMixersChanged": _remote_mixers,
        "soundsChanged": _sounds,
        "soundChanged": Sound.from_dict,
        "soundCategoriesChanged": _sound_categories,
        "windowModeChanged": WindowMode.from_dict,
        "levelMeterChanged": LevelMeterChanged.from_dict,
        "focusedAppChanged": FocusedAppChanged.from_dict,
        "createProfileRequested": CreateProfileRequested.from_dict,
    }
)


def decode_params(method: str, params: JsonValue) -> JsonModel | JsonValue:
    """Convert JSON-RPC parameters to the input accepted by WaveLinkAPI.call()."""
    contract = METHOD_REGISTRY.get(method)
    if contract is None:
        return params
    if not contract.parameter_types:
        if params not in (None, {}, []):
            raise WaveLinkSchemaError(f"{method} doesn't accept params")
        return None
    data = _object(params, method)
    if method == "setOutputDevice":
        return _output_update(data)
    return contract.parameter_types[0].from_dict(data)


def encode_result(method: str, result: MethodResult | JsonValue) -> JsonValue:
    """Restore the JSON-RPC result shape of a successful WaveLinkAPI.call()."""
    if isinstance(result, JsonModel):
        return result.to_dict()
    if isinstance(result, list):
        items: list[JsonValue] = [
            item.to_dict() if isinstance(item, JsonModel) else item for item in result
        ]
        contract = METHOD_REGISTRY.get(method)
        if contract is not None and isinstance(contract._decode, _Collection):
            return {contract._decode.key: items}
        return items
    return result


def decode_notification(method: str, params: JsonValue) -> WaveLinkEvent | None:
    decode = NOTIFICATION_REGISTRY.get(method)
    if decode is None:
        return None
    return decode(_object(params))
