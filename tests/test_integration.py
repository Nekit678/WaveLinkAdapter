"""Exercise the adapter over a loopback Wave Link 3.5 WebSocket."""

from __future__ import annotations

import asyncio
import json
import unittest
from collections.abc import Coroutine
from dataclasses import dataclass
from functools import partial
from typing import Any

import websockets
from websockets.asyncio.server import ServerConnection

from wavelink_adapter import WaveLinkAdapter
from wavelink_adapter.api import (
    ApplicationInfo,
    Channel,
    ChannelUpdate,
    CommandResult,
    CreateProfileRequested,
    FocusedAppChanged,
    FocusedAppSubscription,
    Input,
    InputDevice,
    InputDeviceUpdate,
    InputUpdate,
    JsonValue,
    LevelMeterChanged,
    MainOutput,
    MeterEntry,
    MethodResult,
    Mix,
    MixUpdate,
    Output,
    OutputDevice,
    OutputDevices,
    PluginInfoResult,
    RemoteMixer,
    SetOutputDeviceParams,
    Sound,
    SoundCategory,
    StateSnapshot,
    SubscriptionUpdate,
    TriggerRandomSoundResult,
    WaveLinkEvent,
    WindowMode,
)
from wavelink_adapter.protocol import METHOD_REGISTRY, NOTIFICATION_REGISTRY

INFO: JsonValue = {"appID": "EWL", "interfaceRevision": 3, "version": "3.5.0.5259"}
APP = ApplicationInfo("EWL", 3, version="3.5.0.5259")
MAIN: JsonValue = {"outputDeviceId": "usb", "outputId": "out"}
# Full notifications carry the same payload as the corresponding read.
FULL_EVENTS: dict[str, tuple[JsonValue, WaveLinkEvent]] = {
    "channelsChanged": (
        {"channels": [{"id": "mic", "name": "Mic"}]},
        [Channel("mic", "Mic")],
    ),
    "mixesChanged": ({"mixes": [{"id": "mix", "name": "Mix"}]}, [Mix("mix", "Mix")]),
    "inputDevicesChanged": (
        {"inputDevices": [{"id": "usb", "inputs": [{"id": "mic", "name": "Mic"}]}]},
        [InputDevice("usb", inputs=[Input("mic", "Mic")])],
    ),
    "outputDevicesChanged": (
        {
            "mainOutput": MAIN,
            "outputDevices": [{"id": "usb", "outputs": [{"id": "out", "name": "Out"}]}],
        },
        OutputDevices(
            MainOutput("usb", "out"),
            [OutputDevice("usb", outputs=[Output("out", "Out")])],
        ),
    ),
    "remoteMixersChanged": (
        {"remoteMixers": [{"id": "pc", "name": "PC", "channels": [], "mixes": []}]},
        [RemoteMixer("pc", "PC", [], [])],
    ),
    "soundsChanged": (
        {
            "sounds": [
                {
                    "id": "bell",
                    "friendlyName": "Bell",
                    "categoryId": "fx",
                    "isPlaying": False,
                }
            ]
        },
        [Sound("bell", "Bell", "fx", is_playing=False)],
    ),
    "soundCategoriesChanged": (
        {"categories": [{"id": "fx", "name": "FX"}]},
        [SoundCategory("fx", "FX")],
    ),
    "windowModeChanged": ({"windowMode": "fullSized"}, WindowMode("fullSized")),
}


@dataclass
class RpcCase:
    call: Coroutine[Any, Any, MethodResult]
    params: JsonValue
    result: JsonValue
    expected: MethodResult


class IntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        accepted: asyncio.Future[ServerConnection] = (
            asyncio.get_running_loop().create_future()
        )

        async def handler(socket: ServerConnection) -> None:
            accepted.set_result(socket)
            await socket.wait_closed()

        server = await self.enterAsyncContext(websockets.serve(handler, "127.0.0.1", 0))
        address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        self.api = await self.enterAsyncContext(
            WaveLinkAdapter(addresses=lambda: [address], auto_reconnect=False)
        )
        async with asyncio.timeout(3):
            self.socket = await accepted
            probe = json.loads(await self.socket.recv())
            self.assertEqual(probe["method"], "getApplicationInfo")
            await self.reply(probe["id"], INFO)
            await self.api.wait_until_ready()

    async def reply(self, request_id: int, result: JsonValue) -> None:
        frame = {"jsonrpc": "2.0", "id": request_id, "result": result}
        await self.socket.send(json.dumps(frame))

    async def test_all_methods_with_out_of_order_replies(self) -> None:
        api = self.api
        main = MainOutput("usb", "out")
        input_update: JsonValue = {
            "id": "usb",
            "inputs": [{"id": "mic", "isMuted": True}],
        }
        focus: JsonValue = {"focusedAppChanged": {"isEnabled": True}}
        cases = {
            "getApplicationInfo": RpcCase(api.get_application_info(), None, INFO, APP),
            "getChannels": RpcCase(
                api.get_channels(), None, *FULL_EVENTS["channelsChanged"]
            ),
            "getMixes": RpcCase(api.get_mixes(), None, *FULL_EVENTS["mixesChanged"]),
            "getInputDevices": RpcCase(
                api.get_input_devices(), None, *FULL_EVENTS["inputDevicesChanged"]
            ),
            "getOutputDevices": RpcCase(
                api.get_output_devices(), None, *FULL_EVENTS["outputDevicesChanged"]
            ),
            "getRemoteMixers": RpcCase(
                api.get_remote_mixers(), None, *FULL_EVENTS["remoteMixersChanged"]
            ),
            "getSounds": RpcCase(api.get_sounds(), None, *FULL_EVENTS["soundsChanged"]),
            "getSoundCategories": RpcCase(
                api.get_sound_categories(), None, *FULL_EVENTS["soundCategoriesChanged"]
            ),
            "getWindowMode": RpcCase(
                api.get_window_mode(), None, *FULL_EVENTS["windowModeChanged"]
            ),
            "setPluginInfo": RpcCase(
                api.set_plugin_info(["SD"]),
                {"connectedDevices": ["SD"]},
                {},
                PluginInfoResult(),
            ),
            "setSubscription": RpcCase(
                api.subscribe_focused_app(),
                focus,
                focus,
                SubscriptionUpdate(focused_app_changed=FocusedAppSubscription(True)),
            ),
            "setChannel": RpcCase(
                api.set_channel_mute("mic", True),
                {"id": "mic", "isMuted": True},
                {"id": "mic", "isMuted": True},
                ChannelUpdate("mic", is_muted=True),
            ),
            "setMix": RpcCase(
                api.set_mix_level("mix", 0.75),
                {"id": "mix", "level": 0.75},
                {"id": "mix", "level": 0.7},
                MixUpdate("mix", level=0.7),
            ),
            "setInputDevice": RpcCase(
                api.set_input_mute("usb", "mic", True),
                input_update,
                input_update,
                InputDeviceUpdate("usb", [InputUpdate("mic", is_muted=True)]),
            ),
            "setOutputDevice": RpcCase(
                api.set_output_device(main),
                {"mainOutput": MAIN},
                {"mainOutput": MAIN},
                SetOutputDeviceParams(main_output=main),
            ),
            "addToChannel": RpcCase(
                api.add_to_channel("app", "music"),
                {"appId": "app", "channelId": "music"},
                {"id": "music"},
                Channel("music"),
            ),
            "triggerSound": RpcCase(
                api.trigger_sound("bell"),
                {"id": "bell"},
                {},
                CommandResult(),
            ),
            "triggerRandomSound": RpcCase(
                api.trigger_random_sound(),
                {"scope": "all"},
                {"id": "bell"},
                TriggerRandomSoundResult("bell"),
            ),
            "setWindowMode": RpcCase(
                api.set_window_mode(WindowMode("compacted")),
                {"windowMode": "compacted"},
                {},
                CommandResult(),
            ),
        }
        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            calls = {name: group.create_task(case.call) for name, case in cases.items()}
            requests = [json.loads(await self.socket.recv()) for _ in calls]
            self.assertCountEqual([r["method"] for r in requests], METHOD_REGISTRY)
            for request in reversed(requests):
                method = request["method"]
                case = cases[method]
                self.assertEqual(request["params"], case.params, method)
                await self.reply(request["id"], case.result)
        for name, task in calls.items():
            self.assertEqual(task.result(), cases[name].expected, name)
        self.assertEqual(api.snapshot.channels, (Channel("mic", "Mic"),))
        self.assertEqual(api.snapshot.mixes, (Mix("mix", "Mix"),))

    async def test_all_notifications_update_typed_handlers_and_cache(self) -> None:
        main = MainOutput("usb", "out")
        channel = Channel("mic", "Mic", is_muted=True)
        mix = Mix("mix", "Mix", level=0.5)
        source = InputDevice("usb", inputs=[Input("mic", "Mic", is_muted=True)])
        destination = OutputDevice("usb", outputs=[Output("out", "Out", level=0.5)])
        sound = Sound("bell", "Bell", "fx", is_playing=True)
        meter = LevelMeterChanged(
            channels=[MeterEntry("mic", level_left_percentage=25)]
        )
        focus = FocusedAppChanged("app")
        cases: dict[str, tuple[JsonValue, WaveLinkEvent]] = {
            **FULL_EVENTS,
            "channelChanged": ({"id": "mic", "isMuted": True}, channel),
            "mixChanged": ({"id": "mix", "level": 0.5}, mix),
            "inputDeviceChanged": (
                {"id": "usb", "inputs": [{"id": "mic", "isMuted": True}]},
                source,
            ),
            "outputDeviceChanged": (
                {"id": "usb", "outputs": [{"id": "out", "level": 0.5}]},
                destination,
            ),
            "soundChanged": ({"id": "bell", "isPlaying": True}, sound),
            "levelMeterChanged": (
                {"channels": [{"id": "mic", "levelLeftPercentage": 25}]},
                meter,
            ),
            "focusedAppChanged": ({"id": "app"}, focus),
            "createProfileRequested": (
                {"deviceType": "SD", "mixes": ["mix"]},
                CreateProfileRequested("SD", ["mix"]),
            ),
        }
        self.assertCountEqual(cases, NOTIFICATION_REGISTRY)
        received: asyncio.Queue[tuple[str, WaveLinkEvent]] = asyncio.Queue()

        def record(method: str, event: WaveLinkEvent) -> None:
            received.put_nowait((method, event))

        for name in cases:
            self.api.on_typed(name, partial(record, name))

        async with asyncio.timeout(5):
            for name, (params, _) in cases.items():
                frame = {"jsonrpc": "2.0", "method": name, "params": params}
                await self.socket.send(json.dumps(frame))
            for name, (_, expected) in cases.items():
                self.assertEqual(await received.get(), (name, expected))
        self.assertEqual(
            self.api.snapshot,
            StateSnapshot(
                application_info=APP,
                channels=(channel,),
                mixes=(mix,),
                input_devices=(source,),
                output_devices=(destination,),
                main_output=main,
                remote_mixers=(RemoteMixer("pc", "PC", [], []),),
                sounds=(sound,),
                sound_categories=(SoundCategory("fx", "FX"),),
                window_mode=WindowMode("fullSized"),
                level_meters=meter,
                focused_app=focus,
            ),
        )
