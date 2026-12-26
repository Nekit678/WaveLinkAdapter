"""Public Wave Link operations sharing a single Runtime port."""

from __future__ import annotations

from typing import Literal

from ..protocol import (
    CommandResult,
    SetPluginInfoParams,
    Sound,
    SoundCategory,
    TriggerRandomSoundParams,
    TriggerRandomSoundResult,
    TriggerSoundParams,
    WindowMode,
)
from ..protocol.models import ApplicationInfo, PluginInfoResult
from .devices import DevicesAPI
from .errors import invoke
from .events import EventsAPI
from .mixer import MixerAPI
from .subscriptions import SubscriptionsAPI


class WaveLinkAPI(MixerAPI, DevicesAPI, SubscriptionsAPI, EventsAPI):
    """Application-facing API for one client, valid across reconnects.

    Access this object through WaveLinkAdapter.api or the adapter's async
    context manager. Await wait_until_ready() before sending commands.
    Read snapshot for local state or await a getter to query Wave Link.
    """

    async def get_application_info(self) -> ApplicationInfo:
        """Query application metadata, including the interface revision."""
        return await invoke(self._runtime.call("getApplicationInfo"))

    async def set_plugin_info(self, connected_devices: list[str]) -> PluginInfoResult:
        """Report connected device families for this and future sessions."""
        params = SetPluginInfoParams(connected_devices)
        return await invoke(self._runtime.call("setPluginInfo", params))

    async def get_window_mode(self) -> WindowMode:
        """Query the current Wave Link window layout."""
        return await invoke(self._runtime.call("getWindowMode"))

    async def set_window_mode(self, mode: WindowMode) -> CommandResult:
        """Request a layout. Observe windowModeChanged for the actual layout."""
        return await invoke(self._runtime.call("setWindowMode", mode))

    async def get_sounds(self) -> list[Sound]:
        """Fetch the Soundboard library, including any artwork."""
        return await invoke(self._runtime.call("getSounds"))

    async def get_sound_categories(self) -> list[SoundCategory]:
        """Fetch Soundboard categories in server order."""
        return await invoke(self._runtime.call("getSoundCategories"))

    async def trigger_sound(self, sound_id: str) -> CommandResult:
        """Trigger one sound by its Soundboard ID."""
        return await invoke(
            self._runtime.call("triggerSound", TriggerSoundParams(sound_id))
        )

    async def trigger_random_sound(
        self,
        scope: Literal["all", "category", "uncategorized"] = "all",
        *,
        category_id: str | None = None,
    ) -> TriggerRandomSoundResult:
        """Play a random sound. Only the category scope takes a category UUID."""
        params = TriggerRandomSoundParams(scope, category_id)
        return await invoke(self._runtime.call("triggerRandomSound", params))
