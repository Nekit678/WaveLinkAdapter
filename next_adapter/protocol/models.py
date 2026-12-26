"""Wave Link 3.5 contracts in addition to the published client's models."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Mapping, Self
from uuid import UUID

from wavelink_adapter.models import (
    Channel,
    IdentifiedObject,
    JsonModel,
    JsonValue,
    Mix,
    WaveLinkSchemaError,
)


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

    def __post_init__(self) -> None:
        super().__post_init__()
        # Kept outside dataclass fields so it never becomes a wire property.
        self._category_cleared = False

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

    def to_dict(self) -> dict[str, JsonValue]:
        """Retain an explicit categoryId reset when serializing a patch."""
        data = super().to_dict()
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
