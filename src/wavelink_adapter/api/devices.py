"""Typed operations for Wave Link input and output devices."""

from __future__ import annotations

from ..protocol.models import (
    EffectUpdate,
    InputDevice,
    InputDeviceUpdate,
    InputUpdate,
    LevelValue,
    MainOutput,
    OutputDevices,
    OutputDeviceUpdate,
    OutputDeviceUpdateParams,
    OutputDeviceUpdateResult,
    OutputUpdate,
    SetOutputDeviceParams,
)
from .errors import invoke
from .session import SessionAPI
from .validation import flag, normalized_level


class DevicesAPI(SessionAPI):
    """Read devices and apply typed updates to their inputs and outputs."""

    async def get_input_devices(self) -> list[InputDevice]:
        """Fetch input devices with their nested inputs and effects."""
        return await invoke(self._runtime.call("getInputDevices"))

    async def set_input_device(self, params: InputDeviceUpdate) -> InputDeviceUpdate:
        """Apply a typed update to one or more inputs of a device."""
        return await invoke(self._runtime.call("setInputDevice", params))

    async def _set_input(
        self, device_id: str, update: InputUpdate
    ) -> InputDeviceUpdate:
        return await self.set_input_device(InputDeviceUpdate(device_id, [update]))

    async def set_input_mute(
        self, device_id: str, input_id: str, muted: bool
    ) -> InputDeviceUpdate:
        """Mute or unmute a single hardware input."""
        return await self._set_input(
            device_id, InputUpdate(input_id, is_muted=flag(muted, "muted"))
        )

    async def set_input_gain(
        self, device_id: str, input_id: str, value: float
    ) -> InputDeviceUpdate:
        """Set input gain, clamping the normalized value to [0, 1]."""
        update = InputUpdate(input_id, gain=LevelValue(normalized_level(value)))
        return await self._set_input(device_id, update)

    async def set_input_gain_lock(
        self, device_id: str, input_id: str, enabled: bool
    ) -> InputDeviceUpdate:
        """Enable or disable the input gain lock."""
        update = InputUpdate(input_id, is_gain_lock_on=flag(enabled, "enabled"))
        return await self._set_input(device_id, update)

    async def set_input_mic_pc_mix(
        self, device_id: str, input_id: str, value: float
    ) -> InputDeviceUpdate:
        """Set the microphone/PC balance, clamped to [0, 1]."""
        update = InputUpdate(input_id, mic_pc_mix=LevelValue(normalized_level(value)))
        return await self._set_input(device_id, update)

    async def set_input_effect_enabled(
        self,
        device_id: str,
        input_id: str,
        effect_id: str,
        enabled: bool,
        *,
        dsp: bool = False,
    ) -> InputDeviceUpdate:
        """Select a software effect or a hardware effect with ``dsp=True``."""
        effect = EffectUpdate(effect_id, is_enabled=flag(enabled, "enabled"))
        if flag(dsp, "dsp"):
            update = InputUpdate(input_id, dsp_effects=[effect])
        else:
            update = InputUpdate(input_id, effects=[effect])
        return await self._set_input(device_id, update)

    async def get_output_devices(self) -> OutputDevices:
        """Fetch the output devices and current main output together."""
        return await invoke(self._runtime.call("getOutputDevices"))

    async def set_output_device(
        self, params: OutputDeviceUpdateParams
    ) -> OutputDeviceUpdateResult:
        """Apply an output device or main output update."""
        return await invoke(self._runtime.call("setOutputDevice", params))

    async def set_main_output(
        self, output_device_id: str, output_id: str = ""
    ) -> OutputDeviceUpdateResult:
        """Select the main output or clear it with an empty output ID."""
        main = MainOutput(output_device_id, output_id)
        return await self.set_output_device(SetOutputDeviceParams(main_output=main))

    async def _set_output(
        self, output_device_id: str, update: OutputUpdate
    ) -> OutputDeviceUpdateResult:
        device = OutputDeviceUpdate(output_device_id, outputs=[update])
        return await self.set_output_device(SetOutputDeviceParams(output_device=device))

    async def set_output_level(
        self, output_device_id: str, output_id: str, level: float
    ) -> OutputDeviceUpdateResult:
        """Set the output level, clamped to [0, 1]."""
        update = OutputUpdate(output_id, level=normalized_level(level))
        return await self._set_output(output_device_id, update)

    async def set_output_mute(
        self, output_device_id: str, output_id: str, muted: bool
    ) -> OutputDeviceUpdateResult:
        """Mute or unmute one device output."""
        update = OutputUpdate(output_id, is_muted=flag(muted, "muted"))
        return await self._set_output(output_device_id, update)

    async def set_output_mix(
        self, output_device_id: str, output_id: str, mix_id: str
    ) -> OutputDeviceUpdateResult:
        """Route the selected mix to an output."""
        if not isinstance(mix_id, str):
            raise TypeError("mix_id must be a string")
        update = OutputUpdate(output_id, mix_id=mix_id)
        return await self._set_output(output_device_id, update)

    async def remove_output_from_mix(
        self, output_device_id: str, output_id: str
    ) -> OutputDeviceUpdateResult:
        """Clear the mix assignment for this output."""
        return await self.set_output_mix(output_device_id, output_id, "")
