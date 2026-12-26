from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock

from wavelink_adapter import WaveLinkRpcError, clamp01
from wavelink_adapter.api import (
    Channel,
    ChannelUpdate,
    CommandResult,
    InputDeviceUpdate,
    InputUpdate,
    JsonValue,
    LevelMeterSubscription,
    MixUpdate,
    OutputDeviceUpdate,
    OutputUpdate,
    PluginInfoResult,
    RemoteMixer,
    SoundCategory,
    SubscriptionUpdate,
    TriggerRandomSoundResult,
    WaveLinkAPI,
    WaveLinkDisconnectedError,
    WindowMode,
    WindowModeSettings,
)
from wavelink_adapter.messaging import Connected, MessagingPort, Notification, RpcError
from wavelink_adapter.protocol import Protocol
from wavelink_adapter.runtime import Runtime
from wavelink_adapter.transport import Request


class LevelValidationTests(unittest.TestCase):
    def test_clamp_preserves_normalized_levels_and_limits_extremes(self) -> None:
        self.assertEqual(clamp01(-1), 0.0)
        self.assertEqual(clamp01(0.5), 0.5)
        self.assertEqual(clamp01(2), 1.0)

    def test_clamp_rejects_non_finite_boolean_and_text_values(self) -> None:
        with self.assertRaises(ValueError):
            clamp01(float("nan"))
        with self.assertRaises(ValueError):
            clamp01(float("inf"))
        with self.assertRaises(TypeError):
            clamp01(True)
        with self.assertRaises(TypeError):
            clamp01("0.5")  # type: ignore[arg-type]


class APIOperationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sessions: asyncio.Queue[Connected] = asyncio.Queue()
        notifications: asyncio.Queue[Notification] = asyncio.Queue()
        messaging = AsyncMock(spec_set=MessagingPort)
        messaging.next_session_event.side_effect = self.sessions.get
        messaging.next_notification.side_effect = notifications.get
        self.rpc = messaging.call
        runtime = Runtime(Protocol(messaging).port)
        self.port = runtime.port
        runtime.start()
        self.addAsyncCleanup(runtime.stop)
        await self.connect(1)
        self.api = WaveLinkAPI(self.port)

    async def connect(self, connection_id: int) -> None:
        probe: JsonValue = {"appID": "EWL", "interfaceRevision": 3}
        self.sessions.put_nowait(Connected(connection_id, "local", probe))
        async with asyncio.timeout(1):
            while self.port.connection_id != connection_id:
                await asyncio.sleep(0)
            await self.port.wait_until_ready()

    def requests(self) -> list[tuple[str, JsonValue]]:
        return [call.args for call in self.rpc.await_args_list]

    async def test_operations_capture_mutable_params_before_yielding(self) -> None:
        loop = asyncio.get_running_loop()
        output = OutputDeviceUpdate("dev", [OutputUpdate("phones", is_muted=True)])
        mix = MixUpdate("monitor", level=0.4)
        ids: list[JsonValue] = ["app"]
        expected = [
            ("setOutputDevice", {"outputDevice": output.to_dict()}),
            ("setMix", mix.to_dict()),
            ("custom", {"ids": ["app"]}),
        ]
        self.rpc.side_effect = [payload for _, payload in expected]

        # Mutate immediately after the caller first yields to the event loop.
        loop.call_soon(setattr, output, "outputs", None)
        await self.api.set_output_device(output)
        loop.call_soon(setattr, mix, "id", "stream")
        await self.api.set_mix(mix)
        loop.call_soon(ids.clear)
        await self.api.call("custom", {"ids": ids})
        self.assertEqual(self.requests(), expected)

    async def test_shortcuts_return_the_confirmed_values(self) -> None:
        self.rpc.side_effect = [{}, {"id": "music"}, {"id": "music", "level": 0.9}]
        self.assertEqual(await self.api.set_plugin_info(["SD"]), PluginInfoResult())
        self.assertEqual(
            await self.api.add_to_channel("app", "music"), Channel("music")
        )
        result = await self.api.set_channel_level("music", 1.5)
        self.assertEqual(result, ChannelUpdate("music", level=0.9))
        self.assertEqual(
            self.requests(),
            [
                ("setPluginInfo", {"connectedDevices": ["SD"]}),
                ("addToChannel", {"appId": "app", "channelId": "music"}),
                ("setChannel", {"id": "music", "level": 1.0}),
            ],
        )

    async def test_wave_cast_ids_reach_per_mix_controls_and_meters(self) -> None:
        mic, mix = "remote:pc:mic", "remote:pc:mix"
        channel = {"id": mic, "mixes": [{"id": mix, "level": 0.7}]}
        muted = {"id": mix, "isMuted": True}
        meter = {"type": "channel", "id": mic, "subId": mix, "isEnabled": True}
        self.rpc.side_effect = [
            {"remoteMixers": [{"id": "pc", "name": "PC", "channels": [], "mixes": []}]},
            channel,
            muted,
            {"levelMeterChanged": meter},
        ]
        self.assertEqual(
            await self.api.get_remote_mixers(), [RemoteMixer("pc", "PC", [], [])]
        )
        await self.api.set_channel_mix_level(mic, mix, 0.7)
        self.assertEqual(
            await self.api.set_mix_mute(mix, True), MixUpdate(mix, is_muted=True)
        )
        await self.api.subscribe_level_meter("channel", mic, sub_id=mix)
        self.assertEqual(
            self.requests(),
            [
                ("getRemoteMixers", None),
                ("setChannel", channel),
                ("setMix", muted),
                ("setSubscription", {"levelMeterChanged": meter}),
            ],
        )

    async def test_device_controls_keep_nested_targets(self) -> None:
        min_gain = {"id": "dev", "inputs": [{"id": "mic", "gain": {"value": 0.0}}]}
        max_gain = {"id": "dev", "inputs": [{"id": "mic", "gain": {"value": 1.0}}]}
        balance = {"id": "dev", "inputs": [{"id": "mic", "micPcMix": {"value": 0.0}}]}
        lock = {"id": "dev", "inputs": [{"id": "mic", "isGainLockOn": True}]}
        dsp = {"id": "mic", "dspEffects": [{"id": "fx", "isEnabled": False}]}
        effect = {"id": "dev", "inputs": [dsp]}
        main = {"mainOutput": {"outputDeviceId": "dev", "outputId": "phones"}}
        output = {"id": "dev", "outputs": [{"id": "phones", "mixId": ""}]}
        both = InputDeviceUpdate(
            "dev",
            [InputUpdate("left", is_muted=True), InputUpdate("right", is_muted=False)],
        )
        expected = [
            ("setInputDevice", both.to_dict()),
            ("setInputDevice", min_gain),
            ("setInputDevice", max_gain),
            ("setInputDevice", balance),
            ("setInputDevice", lock),
            ("setInputDevice", effect),
            ("setOutputDevice", main),
            ("setOutputDevice", {"outputDevice": output}),
        ]
        self.rpc.side_effect = [payload for _, payload in expected]
        self.assertEqual(await self.api.set_input_device(both), both)
        await self.api.set_input_gain("dev", "mic", -0.5)
        await self.api.set_input_gain("dev", "mic", 1.5)
        await self.api.set_input_mic_pc_mix("dev", "mic", -1)
        await self.api.set_input_gain_lock("dev", "mic", True)
        await self.api.set_input_effect_enabled("dev", "mic", "fx", False, dsp=True)
        await self.api.set_main_output("dev", "phones")
        await self.api.remove_output_from_mix("dev", "phones")
        self.assertEqual(self.requests(), expected)

    async def test_output_helpers_use_documented_nested_shape(self) -> None:
        outputs = [
            {"id": "phones", "level": 0.4},
            {"id": "phones", "isMuted": True},
            {"id": "phones", "mixId": "monitor"},
        ]
        payloads = [
            {"outputDevice": {"id": "dev", "outputs": [output]}} for output in outputs
        ]
        self.rpc.side_effect = payloads
        await self.api.set_output_level("dev", "phones", 0.4)
        await self.api.set_output_mute("dev", "phones", True)
        await self.api.set_output_mix("dev", "phones", "monitor")
        self.assertEqual(
            self.requests(), [("setOutputDevice", payload) for payload in payloads]
        )

    async def test_invalid_values_never_reach_messaging(self) -> None:
        with self.assertRaises(TypeError):
            await self.api.set_mix_level("mix", True)
        with self.assertRaises(ValueError):
            await self.api.set_output_level("dev", "phones", float("nan"))
        with self.assertRaises(ValueError):
            await self.api.trigger_random_sound("category", category_id="bad-id")
        self.rpc.assert_not_awaited()

    def meter_targets(self) -> dict[str, JsonValue]:
        return {
            "getInputDevices": {
                "inputDevices": [
                    {"id": "usb", "inputs": [{"id": "mic"}]},
                    {"id": "aux", "inputs": [{"id": "mic"}]},
                ]
            },
            "getOutputDevices": {
                "mainOutput": {"outputDeviceId": "dev", "outputId": "phones"},
                "outputDevices": [{"id": "dev", "outputs": [{"id": "phones"}]}],
            },
            "getChannels": {"channels": [{"id": "mic"}]},
            "getMixes": {"mixes": []},
        }

    async def test_subscribe_all_level_meters_uses_unique_local_targets(self) -> None:
        reads = self.meter_targets()

        def reply(method: str, params: JsonValue, **kwargs: object) -> JsonValue:
            return params if method == "setSubscription" else reads[method]

        self.rpc.side_effect = reply
        results = await self.api.subscribe_all_level_meters()
        targets = [
            LevelMeterSubscription("input", "mic", True),
            LevelMeterSubscription("output", "phones", True),
            LevelMeterSubscription("channel", "mic", True),
        ]
        self.assertCountEqual(
            [
                params
                for method, params in self.requests()
                if method == "setSubscription"
            ],
            [{"levelMeterChanged": target.to_dict()} for target in targets],
        )
        self.assertEqual(
            results["input"], [SubscriptionUpdate(level_meter_changed=targets[0])]
        )
        self.assertEqual(results["mix"], [])

    async def test_meter_targets_never_cross_connections(self) -> None:
        reads = self.meter_targets()

        async def reply(method: str, params: JsonValue, **kwargs: object) -> JsonValue:
            if method == "getChannels":
                await self.connect(2)
            return params if method == "setSubscription" else reads[method]

        self.rpc.side_effect = reply
        with self.assertRaises(WaveLinkDisconnectedError):
            await self.api.subscribe_all_level_meters()
        self.assertNotIn("setSubscription", [method for method, _ in self.requests()])

    async def test_revision_three_does_not_repeat_rejected_commands(self) -> None:
        for code, invalid_params in ((-32602, True), (-32004, False)):
            with self.subTest(code=code):
                self.rpc.reset_mock()
                self.rpc.side_effect = RpcError(
                    Request(1, 1, "setChannel"), {"code": code, "message": "Rejected"}
                )
                with self.assertRaises(WaveLinkRpcError) as raised:
                    await self.api.set_channel_mix_mute("mic", "mix", True)
                self.assertIs(raised.exception.is_invalid_params, invalid_params)
                self.rpc.assert_awaited_once()

    async def test_soundboard_and_window_commands(self) -> None:
        category = "bc065550-aad7-4a80-aa01-502a03938c35"
        sound = {
            "id": "bell",
            "friendlyName": "Bell",
            "categoryId": category,
            "isPlaying": False,
        }
        self.rpc.side_effect = [
            {"categories": [{"id": category, "name": "FX"}]},
            {"sounds": [sound]},
            {},
            {"id": "bell"},
            {"windowMode": "fullSized"},
            {},
        ]
        self.assertEqual(
            await self.api.get_sound_categories(), [SoundCategory(category, "FX")]
        )
        sounds = await self.api.get_sounds()
        self.assertEqual(await self.api.trigger_sound(sounds[0].id), CommandResult())
        random = await self.api.trigger_random_sound("category", category_id=category)
        self.assertEqual(random, TriggerRandomSoundResult("bell"))
        self.assertEqual(await self.api.get_window_mode(), WindowMode("fullSized"))
        mode = WindowMode("compacted", WindowModeSettings("mix"))
        self.assertEqual(await self.api.set_window_mode(mode), CommandResult())
        self.assertEqual(
            self.requests(),
            [
                ("getSoundCategories", None),
                ("getSounds", None),
                ("triggerSound", {"id": "bell"}),
                ("triggerRandomSound", {"scope": "category", "categoryId": category}),
                ("getWindowMode", None),
                (
                    "setWindowMode",
                    {"windowMode": "compacted", "settings": {"mixId": "mix"}},
                ),
            ],
        )
