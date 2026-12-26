"""Wave Link model definitions for requests, results and partial notifications."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, Self, TypeAlias
from uuid import UUID

# Explicit re-exports for consumers of this typed module.
from ..messaging import JsonValue as JsonValue  # noqa: PLC0414
from .codec import JsonModel as JsonModel  # noqa: PLC0414
from .codec import WaveLinkSchemaError as WaveLinkSchemaError  # noqa: PLC0414


@dataclass(slots=True)
class ApplicationInfo(JsonModel):
    """The application's identity and supported interface revision."""

    app_id: str = field(metadata={"json_name": "appID"})
    interface_revision: int | str
    operating_system: str | None = None
    name: str | None = None
    version: str | None = None
    build: int | None = None

    def _validate_model(self) -> None:
        if self.app_id != "EWL":
            raise WaveLinkSchemaError("Unexpected appID")
        # Preserve the wire spelling, including decimal strings from older builds.
        revision = self.interface_revision
        if isinstance(revision, str) and revision.isdecimal():
            try:
                revision = int(revision)
            except ValueError as exc:
                raise WaveLinkSchemaError("Invalid interfaceRevision") from exc
        if type(revision) is not int or revision < 1:
            raise WaveLinkSchemaError("Invalid interfaceRevision")


@dataclass(slots=True)
class IdentifiedObject(JsonModel):
    """A Wave Link object addressed by a server-assigned string ID."""

    id: str


@dataclass(slots=True)
class PluginInfoResult(JsonModel):
    """Acknowledgement for a plugin device report."""


@dataclass(slots=True)
class ImageInfo(JsonModel):
    """Icon metadata associated with a channel or mix."""

    img_data: str | None = None
    is_app_icon: bool | None = None
    name: str | None = None


@dataclass(slots=True)
class Application(IdentifiedObject):
    """An application currently routed to a channel."""

    name: str | None = None


@dataclass(slots=True)
class Effect(IdentifiedObject):
    """An effect found on a channel or an input."""

    name: str | None = None
    is_enabled: bool | None = None
    is_supported: bool | None = None


@dataclass(slots=True)
class EffectUpdate(IdentifiedObject):
    """Switch an effect by its identifier."""

    is_enabled: bool | None = None


@dataclass(slots=True)
class _MixTarget(JsonModel):
    """Wave Link can use either id or mixId for the mix within a channel."""

    id: str | None = None
    mix_id: str | None = None
    level: float | None = None
    is_muted: bool | None = None

    def _validate_model(self) -> None:
        if self.id is None and self.mix_id is None:
            raise WaveLinkSchemaError(f"{type(self).__name__} requires id or mixId")
        if self.id is not None and self.mix_id is not None and self.id != self.mix_id:
            raise WaveLinkSchemaError("conflicting mixes.id and mixes.mixId")

    @property
    def identifier(self) -> str:
        """Return the target regardless of the received wire spelling."""
        if self.id is not None:
            return self.id
        if self.mix_id is not None:
            return self.mix_id
        raise WaveLinkSchemaError("Missing mix identifier")


@dataclass(slots=True)
class ChannelMix(_MixTarget):
    """A channel's settings for one mix."""


@dataclass(slots=True)
class ChannelMixUpdate(_MixTarget):
    """A requested change to the channel within one mix."""


@dataclass(slots=True)
class Channel(IdentifiedObject):
    """One local or remote channel, including partial channelChanged updates."""

    name: str | None = None
    type: str | None = None
    mixes: list[ChannelMix] | None = None
    level: float | None = None
    is_muted: bool | None = None
    apps: list[Application] | None = None
    effects: list[Effect] | None = None
    image: ImageInfo | None = None


@dataclass(slots=True)
class ChannelUpdate(IdentifiedObject):
    """Global and per-mix changes for one channel."""

    level: float | None = None
    is_muted: bool | None = None
    mixes: list[ChannelMixUpdate] | None = None
    effects: list[EffectUpdate] | None = None


@dataclass(slots=True)
class Mix(IdentifiedObject):
    """Mix state as returned by the local or a remote mixer."""

    name: str | None = None
    level: float | None = None
    is_muted: bool | None = None
    image: ImageInfo | None = None


@dataclass(slots=True)
class MixUpdate(IdentifiedObject):
    """Changes to the mix master controls."""

    level: float | None = None
    is_muted: bool | None = None


@dataclass(slots=True)
class LevelValue(JsonModel):
    """An input control value and its device-specific range and scale."""

    value: float
    min: float | None = None
    max: float | None = None
    look_up_table: list[JsonValue] | None = None
    is_inverted: bool | None = None
    unit: str | None = None
    step_size: float | None = None


@dataclass(slots=True)
class Input(IdentifiedObject):
    """An input, its gain controls and its software and DSP effects."""

    name: str | None = None
    gain: LevelValue | None = None
    mic_pc_mix: LevelValue | None = None
    is_muted: bool | None = None
    is_gain_lock_on: bool | None = None
    effects: list[Effect] | None = None
    dsp_effects: list[Effect] | None = None


@dataclass(slots=True)
class InputUpdate(IdentifiedObject):
    """Changes to a single input within setInputDevice."""

    gain: LevelValue | None = None
    mic_pc_mix: LevelValue | None = None
    is_muted: bool | None = None
    is_gain_lock_on: bool | None = None
    effects: list[EffectUpdate] | None = None
    dsp_effects: list[EffectUpdate] | None = None


@dataclass(slots=True)
class _Device(IdentifiedObject):
    name: str | None = None
    device_type: str | None = None
    is_wave_device: bool | None = None


@dataclass(slots=True)
class InputDevice(_Device):
    """A source device and the inputs it exposes."""

    inputs: list[Input] | None = None


@dataclass(slots=True)
class InputDeviceUpdate(IdentifiedObject):
    """A batch of input changes for one source device."""

    inputs: list[InputUpdate]


@dataclass(slots=True)
class Output(IdentifiedObject):
    """An output's volume, routing and mute capability."""

    name: str | None = None
    is_muted: bool | None = None
    level: float | None = None
    mix_id: str | None = None
    supports_mute: bool | None = None


@dataclass(slots=True)
class OutputUpdate(IdentifiedObject):
    """A change to one output, with an empty mix ID clearing its routing."""

    level: float | None = None
    is_muted: bool | None = None
    mix_id: str | None = None


@dataclass(slots=True)
class OutputDevice(_Device):
    """A destination device with its available outputs."""

    outputs: list[Output] | None = None


@dataclass(slots=True)
class OutputDeviceUpdate(IdentifiedObject):
    """A batch of changes to the outputs of one device."""

    outputs: list[OutputUpdate] | None = None


@dataclass(slots=True)
class MainOutput(JsonModel):
    """A device and output pair identifying the main destination."""

    output_device_id: str
    output_id: str


@dataclass(slots=True)
class OutputDevices(JsonModel):
    """The full output device collection and main output selection."""

    main_output: MainOutput
    output_devices: list[OutputDevice]


@dataclass(slots=True)
class SetOutputDeviceParams(JsonModel):
    """Update the main output, one output device, or both."""

    main_output: MainOutput | None = None
    output_device: OutputDeviceUpdate | None = None

    def _validate_model(self) -> None:
        if self.main_output is None and self.output_device is None:
            raise WaveLinkSchemaError(
                "setOutputDevice requires mainOutput or outputDevice"
            )


OutputDeviceUpdateParams: TypeAlias = (
    SetOutputDeviceParams | MainOutput | OutputDeviceUpdate
)
OutputDeviceUpdateResult: TypeAlias = OutputDeviceUpdateParams


@dataclass(slots=True)
class FocusedAppChannel(Channel):
    """The channel associated with the focused application, possibly just an ID."""


@dataclass(slots=True)
class FocusedAppChanged(IdentifiedObject):
    """The newly focused application and its optional channel."""

    name: str | None = None
    channel: FocusedAppChannel | None = None


@dataclass(slots=True)
class MeterEntry(IdentifiedObject):
    """A stereo sample, optionally qualified by a sub-target."""

    sub_id: str | None = None
    level_left_percentage: float | None = None
    level_right_percentage: float | None = None


@dataclass(slots=True)
class LevelMeterChanged(JsonModel):
    """The sets of meter readings included in a single notification."""

    input_devices: list[MeterEntry] | None = None
    output_devices: list[MeterEntry] | None = None
    channels: list[MeterEntry] | None = None
    mixes: list[MeterEntry] | None = None


@dataclass(slots=True)
class CreateProfileRequested(JsonModel):
    """Wave Link's request for a profile for a device and its mixes."""

    device_type: str | None = None
    mixes: list[str] | None = None


LevelMeterType: TypeAlias = Literal["input", "output", "channel", "mix"]


@dataclass(slots=True)
class LevelMeterSubscription(JsonModel):
    """Select a single meter or a sub-target for server notifications."""

    type: LevelMeterType
    id: str
    is_enabled: bool
    sub_id: str | None = None


@dataclass(slots=True)
class FocusedAppSubscription(JsonModel):
    """Choose whether to receive focused application events."""

    is_enabled: bool


@dataclass(slots=True)
class SubscriptionUpdate(JsonModel):
    """Server-side changes for one or both notification families."""

    focused_app_changed: FocusedAppSubscription | None = None
    level_meter_changed: LevelMeterSubscription | None = None

    def _validate_model(self) -> None:
        if self.focused_app_changed is None and self.level_meter_changed is None:
            raise WaveLinkSchemaError("setSubscription requires at least one change")


@dataclass(slots=True)
class RemoteMixer(IdentifiedObject):
    """Wave Cast mixer with server-assigned IDs for its channels and mixes."""

    name: str
    channels: list[Channel]
    mixes: list[Mix]


@dataclass(slots=True)
class SoundCategory(IdentifiedObject):
    """A Soundboard category returned by getSoundCategories."""

    name: str


@dataclass(slots=True)
class SoundImage(JsonModel):
    """Artwork supplied by Wave Link or selected by the user."""

    img_data: str = field(metadata={"json_name": "imgData"})
    is_user_image: bool = field(metadata={"json_name": "isUserImage"})


@dataclass
class Sound(IdentifiedObject):
    """A Soundboard entry or a partial soundChanged notification."""

    friendly_name: str | None = field(
        default=None, metadata={"json_name": "friendlyName"}
    )
    category_id: str | None = field(default=None, metadata={"json_name": "categoryId"})
    image: SoundImage | None = None
    is_playing: bool | None = field(default=None, metadata={"json_name": "isPlaying"})
    progress: float | None = None
    # Dataclass equality and replace() must preserve an explicit categoryId reset.
    _category_cleared: bool = field(
        default=False, kw_only=True, repr=False, metadata={"json_ignore": True}
    )

    def __setattr__(self, name: str, value: object) -> None:
        # Assigning a category supersedes an earlier explicit null.
        if name == "category_id" and value is not None:
            self._category_cleared = False
        super().__setattr__(name, value)

    @property
    def has_category_id(self) -> bool:
        """An explicit null clears the category. An omitted key leaves it alone."""
        return self.category_id is not None or self._category_cleared

    @classmethod
    def from_dict(cls, value: Mapping[str, Any], *, path: str = "") -> Self:
        """Preserve the distinction between an omitted and a cleared category."""
        sound = super().from_dict(value, path=path)
        sound._category_cleared = "categoryId" in value and sound.category_id is None
        return sound

    def to_dict(self, *, path: str = "") -> dict[str, JsonValue]:
        """Retain an explicit categoryId reset when serializing a patch."""
        data = super().to_dict(path=path)
        if self.has_category_id:
            data["categoryId"] = self.category_id
        return data

    def merged_with(self, update: Sound) -> Sound:
        """Apply a soundChanged patch without retaining stale playback progress."""
        data = self.to_dict()
        if update.is_playing is not None and update.is_playing != self.is_playing:
            data.pop("progress", None)
        data.update(update.to_dict())
        return Sound.from_dict(data)


@dataclass(slots=True)
class TriggerSoundParams(IdentifiedObject):
    """Select one sound by its Soundboard ID."""

    def _validate_model(self) -> None:
        if not isinstance(self.id, str) or not self.id.strip():
            raise WaveLinkSchemaError("triggerSound requires a non-empty id")


@dataclass(slots=True)
class TriggerRandomSoundParams(JsonModel):
    """Select the whole board, a category, or sounds without a category."""

    scope: Literal["all", "category", "uncategorized"]
    category_id: str | None = field(default=None, metadata={"json_name": "categoryId"})

    def _validate_model(self) -> None:
        if self.scope == "category":
            if not isinstance(self.category_id, str) or not self.category_id:
                raise WaveLinkSchemaError("scope category requires categoryId")
            try:
                UUID(self.category_id)
            except ValueError as exc:
                raise WaveLinkSchemaError("categoryId must be a UUID") from exc
        elif self.category_id is not None:
            raise WaveLinkSchemaError("categoryId requires scope category")


@dataclass(slots=True)
class TriggerRandomSoundResult(IdentifiedObject):
    """ID of the sound Wave Link selected for playback."""


@dataclass(slots=True)
class WindowModeSettings(JsonModel):
    """Optional settings accompanying a Wave Link window mode."""

    mix_id: str | None = field(default=None, metadata={"json_name": "mixId"})


@dataclass(slots=True)
class WindowMode(JsonModel):
    """Current or requested Wave Link window layout."""

    window_mode: Literal["fullSized", "compacted", "horizontalCompact"] = field(
        metadata={"json_name": "windowMode"}
    )
    settings: WindowModeSettings | None = None


@dataclass(slots=True)
class CommandResult(JsonModel):
    """Acknowledgement for triggerSound and setWindowMode, normally an empty object."""
