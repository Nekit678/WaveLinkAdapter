"""Typed mixer controls for local and Wave Cast targets."""

from __future__ import annotations

from ..protocol import AddToChannelParams, RemoteMixer
from ..protocol.models import (
    Channel,
    ChannelMixUpdate,
    ChannelUpdate,
    EffectUpdate,
    Mix,
    MixUpdate,
)
from .errors import invoke
from .session import SessionAPI
from .validation import flag, normalized_level


class MixerAPI(SessionAPI):
    """Use channel and mix identifiers as supplied by Wave Link."""

    async def get_channels(self) -> list[Channel]:
        """Fetch the local mixer channels in server order."""
        return await invoke(self._runtime.call("getChannels"))

    async def set_channel(self, params: ChannelUpdate) -> ChannelUpdate:
        """Apply a partial update and return the values acknowledged by Wave Link."""
        return await invoke(self._runtime.call("setChannel", params))

    async def set_channel_level(self, channel_id: str, level: float) -> ChannelUpdate:
        """Set the global channel level, clamped to [0, 1]."""
        return await self.set_channel(
            ChannelUpdate(channel_id, level=normalized_level(level))
        )

    async def set_channel_mute(self, channel_id: str, muted: bool) -> ChannelUpdate:
        """Mute or unmute the channel globally."""
        return await self.set_channel(
            ChannelUpdate(channel_id, is_muted=flag(muted, "muted"))
        )

    async def set_channel_mix_level(
        self, channel_id: str, mix_id: str, level: float
    ) -> ChannelUpdate:
        """Set the level in just one mix, clamped to [0, 1]."""
        mix = ChannelMixUpdate(id=mix_id, level=normalized_level(level))
        return await self.set_channel(ChannelUpdate(channel_id, mixes=[mix]))

    async def set_channel_mix_mute(
        self, channel_id: str, mix_id: str, muted: bool
    ) -> ChannelUpdate:
        """Mute or unmute a channel in just one mix."""
        mix = ChannelMixUpdate(id=mix_id, is_muted=flag(muted, "muted"))
        return await self.set_channel(ChannelUpdate(channel_id, mixes=[mix]))

    async def set_channel_effect_enabled(
        self, channel_id: str, effect_id: str, enabled: bool
    ) -> ChannelUpdate:
        """Enable or disable one effect on the channel."""
        effect = EffectUpdate(effect_id, is_enabled=flag(enabled, "enabled"))
        return await self.set_channel(ChannelUpdate(channel_id, effects=[effect]))

    async def add_to_channel(self, app_id: str, channel_id: str) -> Channel:
        """Assign an application to a channel and return the updated channel."""
        params = AddToChannelParams(app_id, channel_id)
        return await invoke(self._runtime.call("addToChannel", params))

    async def get_mixes(self) -> list[Mix]:
        """Fetch local mixes in server order."""
        return await invoke(self._runtime.call("getMixes"))

    async def set_mix(self, params: MixUpdate) -> MixUpdate:
        """Apply a partial update to a mix."""
        return await invoke(self._runtime.call("setMix", params))

    async def set_mix_level(self, mix_id: str, level: float) -> MixUpdate:
        """Set the master level of a mix, clamped to [0, 1]."""
        return await self.set_mix(MixUpdate(mix_id, level=normalized_level(level)))

    async def set_mix_mute(self, mix_id: str, muted: bool) -> MixUpdate:
        """Mute or unmute a mix."""
        return await self.set_mix(MixUpdate(mix_id, is_muted=flag(muted, "muted")))

    async def get_remote_mixers(self) -> list[RemoteMixer]:
        """Fetch Wave Cast mixers with their remote channel and mix IDs."""
        return await invoke(self._runtime.call("getRemoteMixers"))
