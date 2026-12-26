"""Wave Link method and notification contracts over decoded JSON values."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Final, TypeAlias, TypeVar

from wavelink_adapter.models import (
    ApplicationInfo,
    Channel,
    ChannelUpdate,
    CreateProfileRequested,
    EffectUpdate,
    FocusedAppChanged,
    Input,
    InputDevice,
    InputDeviceUpdate,
    InputUpdate,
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
    SetOutputDeviceParams,
    SubscriptionUpdate,
    WaveLinkSchemaError,
)

from ..messaging import JsonValue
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


def _check_input_metadata(
    device: InputDevice | InputDeviceUpdate, path: str = ""
) -> None:
    # The published models retain these revision 3 fields in extra.
    inputs: Sequence[Input | InputUpdate] | None = device.inputs
    for index, item in enumerate(inputs or ()):
        prefix = f"{path}inputs[{index}]"
        if item.gain is not None:
            unit = item.gain.extra.get("unit")
            if unit is not None and not isinstance(unit, str):
                raise WaveLinkSchemaError(f"{prefix}.gain.unit must be a string")
        if item.mic_pc_mix is not None:
            step = item.mic_pc_mix.extra.get("stepSize")
            if step is not None and type(step) not in (int, float):
                raise WaveLinkSchemaError(
                    f"{prefix}.micPcMix.stepSize must be a number"
                )


def _check_output_metadata(device: OutputDevice, path: str) -> None:
    for index, output in enumerate(device.outputs or ()):
        supported = output.extra.get("supportsMute")
        if supported is not None and not isinstance(supported, bool):
            raise WaveLinkSchemaError(
                f"{path}outputs[{index}].supportsMute must be a boolean"
            )


def _input_device(data: JsonObject) -> InputDevice:
    device = InputDevice.from_dict(data)
    _check_input_metadata(device)
    return device


def _output_device(data: JsonObject) -> OutputDevice:
    device = OutputDevice.from_dict(data)
    _check_output_metadata(device, "")
    return device


def _output_devices(data: JsonObject) -> OutputDevices:
    result = OutputDevices.from_dict(data)
    for index, device in enumerate(result.output_devices):
        _check_output_metadata(device, f"outputDevices[{index}].")
    return result


def _focused_app(data: JsonObject) -> FocusedAppChanged:
    event = FocusedAppChanged.from_dict(data)
    if event.channel is not None:
        # Revision 3 can include the complete channel behind the legacy ID.
        Channel.from_dict(_object(data["channel"], "channel"), path="channel")
    return event


def _collection(
    key: str, model: type[ModelT], check: Callable[[ModelT, str], None] | None = None
) -> Callable[[JsonObject], list[ModelT]]:
    def decode(data: JsonObject) -> list[ModelT]:
        items = data.get(key)
        if not isinstance(items, list):
            raise WaveLinkSchemaError(f"{key} must be a list")
        result = []
        for index, item in enumerate(items):
            path = f"{key}[{index}]"
            entry = model.from_dict(_object(item, path), path=path)
            if check is not None:
                check(entry, f"{path}.")
            result.append(entry)
        return result

    return decode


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
        for field in fields:
            _match(requested.get(field), received.get(field), f"{key}.{field}")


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
                if mix.id is not None and mix.id != mix.mix_id:
                    raise WaveLinkSchemaError("conflicting mixes.id and mixes.mixId")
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
                # Extra fields can supply omitted optional keys, even in nested models.
                checked = model.from_dict(payload)
                if isinstance(checked, InputDeviceUpdate):
                    _check_input_metadata(checked)
                return payload
        expected = " or ".join(model.__name__ for model in self.parameter_types)
        raise WaveLinkSchemaError(f"expected {expected}, got {type(params).__name__}")

    def decode_result(self, result: JsonValue, params: JsonValue) -> MethodResult:
        """Decode a successful result against the parameters sent for this call."""
        data = _object(result)
        model = self._decode(data)
        if isinstance(model, InputDeviceUpdate):
            _check_input_metadata(model)
        if self._check_result is not None:
            self._check_result(_object(params, "params"), data)
        return model


GET_APPLICATION_INFO: Final = "getApplicationInfo"


def validate_application(result: JsonValue) -> None:
    """Reject other services and unsupported revisions during the connection probe."""
    if not isinstance(result, dict) or result.get("appID") != "EWL":
        raise ValueError("Unexpected appID")
    revision = result.get("interfaceRevision")
    if isinstance(revision, str) and revision.isdecimal():
        revision = int(revision)
    if type(revision) is not int or revision < 1:
        raise ValueError("Invalid interfaceRevision")


def _check_sound(sound: Sound, path: str) -> None:
    # Only soundChanged can be a patch. A full board always includes categoryId,
    # even when the sound has no category.
    if sound.friendly_name is None:
        raise WaveLinkSchemaError(f"{path}friendlyName must be a string")
    if not sound.has_category_id:
        raise WaveLinkSchemaError(f"missing required field {path}categoryId")
    if sound.is_playing is None:
        raise WaveLinkSchemaError(f"{path}isPlaying must be a boolean")


_channels = _collection("channels", Channel)
_mixes = _collection("mixes", Mix)
_input_devices = _collection("inputDevices", InputDevice, _check_input_metadata)
_remote_mixers = _collection("remoteMixers", RemoteMixer)
_sounds = _collection("sounds", Sound, _check_sound)
_sound_categories = _collection("categories", SoundCategory)

METHOD_REGISTRY: Mapping[str, MethodContract] = MappingProxyType(
    {
        GET_APPLICATION_INFO: MethodContract(ApplicationInfo.from_dict),
        "getChannels": MethodContract(_channels),
        "getMixes": MethodContract(_mixes),
        "getInputDevices": MethodContract(_input_devices),
        "getOutputDevices": MethodContract(_output_devices),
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
        "inputDeviceChanged": _input_device,
        "outputDevicesChanged": _output_devices,
        "outputDeviceChanged": _output_device,
        "remoteMixersChanged": _remote_mixers,
        "soundsChanged": _sounds,
        "soundChanged": Sound.from_dict,
        "soundCategoriesChanged": _sound_categories,
        "windowModeChanged": WindowMode.from_dict,
        "levelMeterChanged": LevelMeterChanged.from_dict,
        "focusedAppChanged": _focused_app,
        "createProfileRequested": CreateProfileRequested.from_dict,
    }
)


def decode_notification(method: str, params: JsonValue) -> WaveLinkEvent | None:
    decode = NOTIFICATION_REGISTRY.get(method)
    if decode is None:
        return None
    return decode(_object(params))
