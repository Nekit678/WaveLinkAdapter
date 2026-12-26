from __future__ import annotations

import asyncio
import unittest
from typing import (
    Literal,
    assert_type,
    get_args,
    get_origin,
    get_overloads,
    get_type_hints,
)
from unittest.mock import AsyncMock

from wavelink_adapter.messaging import (
    Connected,
    ConnectionFailed,
    Disconnected,
    JsonValue,
    Messaging,
    MessagingPort,
    MessagingStopped,
    Notification,
    RpcError,
    SessionEvent,
)
from wavelink_adapter.protocol import (
    METHOD_REGISTRY,
    AddToChannelParams,
    CommandResult,
    ContractError,
    DynamicMethod,
    Protocol,
    ProtocolNotification,
    ProtocolPort,
    RemoteMixer,
    SetPluginInfoParams,
    Sound,
    SoundCategory,
    SoundImage,
    TriggerRandomSoundParams,
    TriggerRandomSoundResult,
    TriggerSoundParams,
    WaveLinkEvent,
    WindowMode,
    WindowModeSettings,
    decode_params,
    encode_result,
)
from wavelink_adapter.protocol.models import (
    ApplicationInfo,
    Channel,
    ChannelMix,
    ChannelMixUpdate,
    ChannelUpdate,
    CreateProfileRequested,
    FocusedAppChanged,
    FocusedAppChannel,
    FocusedAppSubscription,
    Input,
    InputDevice,
    InputDeviceUpdate,
    InputUpdate,
    JsonModel,
    LevelMeterChanged,
    LevelMeterSubscription,
    LevelValue,
    MainOutput,
    MeterEntry,
    Mix,
    MixUpdate,
    OutputDevice,
    OutputDevices,
    OutputDeviceUpdate,
    OutputUpdate,
    PluginInfoResult,
    SetOutputDeviceParams,
    SubscriptionUpdate,
    WaveLinkSchemaError,
)
from wavelink_adapter.transport import Incoming, Request, Response, TransportPorts
from wavelink_adapter.wave_link import WAVE_LINK_PROBE


class ProtocolTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.port = AsyncMock(spec_set=MessagingPort)
        self.protocol = Protocol(self.port)

    def test_typed_methods_match_the_registry_without_a_plain_string_overload(
        self,
    ) -> None:
        names: list[str] = []
        for signature in get_overloads(ProtocolPort.call):
            method = get_type_hints(signature)["method"]
            if method is DynamicMethod:
                continue
            self.assertIs(get_origin(method), Literal)
            names.extend(get_args(method))
        self.assertCountEqual(names, METHOD_REGISTRY)

    async def test_runtime_can_substitute_the_port_without_messaging(self) -> None:
        async def read_channels(port: ProtocolPort) -> list[Channel]:
            return await port.call("getChannels")

        fake = AsyncMock(spec_set=ProtocolPort)
        fake.call.return_value = [Channel(id="mic")]
        self.assertEqual(await read_channels(fake), [Channel(id="mic")])
        fake.call.assert_awaited_once_with("getChannels")

    async def test_runtime_port_exposes_only_typed_calls_and_event_reads(self) -> None:
        port: ProtocolPort = self.protocol.port
        self.assertEqual(
            {name for name in dir(port) if not name.startswith("_")},
            {"call", "next_notification", "next_session_event"},
        )
        self.port.call.return_value = {"channels": [{"id": "mic"}]}
        channels = await port.call("getChannels", timeout=1.5)
        assert_type(channels, list[Channel])
        self.assertEqual(channels, [Channel(id="mic")])
        self.port.call.assert_awaited_once_with("getChannels", None, timeout=1.5)

        params: JsonValue = {"id": "mic", "isMuted": True}
        self.port.next_notification.return_value = Notification(
            7, "channelChanged", params
        )
        notification = await port.next_notification()
        assert_type(notification, ProtocolNotification)
        self.assertEqual(notification.event, Channel(id="mic", is_muted=True))
        self.assertIs(notification.params, params)
        self.assertEqual(notification.connection_id, 7)

    async def test_runtime_port_survives_reconnect_and_propagates_errors(self) -> None:
        port: ProtocolPort = self.protocol.port
        for event in (
            Connected(1, "local", None),
            Disconnected(1, "lost", 0),
            Connected(2, "local", None),
        ):
            self.port.next_session_event.return_value = event
            self.assertIs(await port.next_session_event(), event)
            self.assertIs(port, self.protocol.port)

        update = ChannelUpdate(id="mic", is_muted=True)
        self.port.call.side_effect = [
            "invalid",
            {"id": "mic", "isMuted": True},
            MessagingStopped(),
        ]
        with self.assertRaisesRegex(ContractError, "setChannel.*result"):
            await port.call("setChannel", update)
        result = await port.call("setChannel", update)
        assert_type(result, ChannelUpdate)
        self.assertEqual(result, update)
        with self.assertRaises(MessagingStopped):
            await port.call("getChannels")

    def test_runtime_port_operations_are_read_only(self) -> None:
        port = self.protocol.port
        for name in ("call", "next_notification", "next_session_event"):
            with self.subTest(name=name), self.assertRaises(AttributeError):
                setattr(port, name, AsyncMock())
            with self.subTest(name=name), self.assertRaises(AttributeError):
                delattr(port, name)

    async def test_calls_can_be_bound_to_a_connection(self) -> None:
        port = self.protocol.port
        self.port.call.return_value = {"channels": []}
        channels = await port.call("getChannels", timeout=1, expected_connection_id=7)
        assert_type(channels, list[Channel])
        self.assertEqual(channels, [])
        self.port.call.assert_awaited_once_with(
            "getChannels", None, timeout=1, expected_connection_id=7
        )
        self.port.call.side_effect = ConnectionError("stale")
        with self.assertRaisesRegex(ConnectionError, "stale"):
            await port.call(DynamicMethod("custom"), [1], expected_connection_id=7)
        self.port.call.assert_awaited_with(
            "custom", [1], timeout=None, expected_connection_id=7
        )

    async def test_set_channel_encodes_params_and_decodes_server_values(self) -> None:
        self.port.call.return_value = {"id": "mic", "isMuted": False}
        update = ChannelUpdate(id="mic", is_muted=True)
        result = await self.protocol.call("setChannel", update, timeout=1.5)
        self.port.call.assert_awaited_once_with(
            "setChannel", {"id": "mic", "isMuted": True}, timeout=1.5
        )
        assert_type(result, ChannelUpdate)
        self.assertEqual(result, ChannelUpdate(id="mic", is_muted=False))
        self.assertTrue(update.is_muted)

    async def test_get_channels_preserves_order_nested_models_and_extra(self) -> None:
        self.port.call.return_value = {
            "channels": [
                {"id": "mic", "mixes": [{"mixId": "stream"}], "newField": [1]},
                {"id": "game"},
            ]
        }
        channels = await self.protocol.call("getChannels")
        self.port.call.assert_awaited_once_with("getChannels", None, timeout=None)
        assert_type(channels, list[Channel])
        self.assertEqual(
            channels,
            [
                Channel(
                    id="mic",
                    mixes=[ChannelMix(mix_id="stream")],
                    extra={"newField": [1]},
                ),
                Channel(id="game"),
            ],
        )

    async def test_bad_params_are_rejected_before_messaging(self) -> None:
        invalid = ChannelUpdate(id="mic")
        invalid.level = float("nan")
        cases: list[tuple[str, JsonModel | JsonValue]] = [
            ("getChannels", {}),
            ("setChannel", None),
            ("setChannel", {"id": "mic"}),
            ("setChannel", MixUpdate(id="mic")),
            ("getSounds", {}),
            ("triggerSound", {"id": "bell"}),
            ("triggerRandomSound", TriggerSoundParams("bell")),
            ("setWindowMode", None),
            ("setChannel", invalid),
            ("unregistered", ChannelUpdate(id="mic")),
        ]
        for method, params in cases:
            with (
                self.subTest(params=params),
                self.assertRaisesRegex(ContractError, f"{method}.*params"),
            ):
                await self.protocol.call(DynamicMethod(method), params)
        self.port.call.assert_not_awaited()

    async def test_extra_fields_cannot_bypass_nested_parameter_types(self) -> None:
        update = ChannelUpdate(
            id="mic",
            mixes=[ChannelMixUpdate(id="stream", extra={"isMuted": "yes"})],
        )
        with self.assertRaisesRegex(ContractError, r"setChannel.*mixes\[0\]\.isMuted"):
            await self.protocol.call("setChannel", update)
        self.port.call.assert_not_awaited()

    async def test_bad_results_report_method_and_failing_field(self) -> None:
        for method, params, result, path in (
            ("setChannel", ChannelUpdate(id="mic"), "ok", "object"),
            ("getChannels", None, {}, "channels"),
            ("getChannels", None, {"channels": None}, "channels"),
            ("getChannels", None, {"channels": [1]}, r"channels\[0\]"),
            ("getChannels", None, {"channels": [{"id": False}]}, r"channels\[0\].id"),
            ("getOutputDevices", None, {"outputDevices": []}, "mainOutput"),
            ("getSounds", None, {"sounds": [{"id": "bell"}]}, "friendlyName"),
            ("getSoundCategories", None, {"categories": [{"id": "fx"}]}, "name"),
            ("getRemoteMixers", None, {"remoteMixers": [False]}, r"remoteMixers\[0\]"),
            ("getWindowMode", None, {"windowMode": "invalid"}, "windowMode"),
            ("triggerSound", TriggerSoundParams("bell"), None, "object"),
            ("triggerRandomSound", TriggerRandomSoundParams("all"), {}, "id"),
            ("setWindowMode", WindowMode("fullSized"), True, "object"),
        ):
            self.port.call.return_value = result
            with (
                self.subTest(result=result),
                self.assertRaisesRegex(
                    ContractError, f"{method}.*result.*{path}"
                ) as caught,
            ):
                await self.protocol.call(DynamicMethod(method), params)
            self.assertEqual(caught.exception.method, method)
            self.assertIsInstance(caught.exception.__cause__, WaveLinkSchemaError)

    async def test_updates_reject_responses_for_a_different_target(self) -> None:
        for method, params, result, field in (
            ("setChannel", ChannelUpdate(id="mic"), {"id": "game"}, "id"),
            ("setMix", MixUpdate(id="monitor"), {"id": "stream"}, "id"),
            ("addToChannel", AddToChannelParams("app", "game"), {"id": "mic"}, "id"),
            (
                "setInputDevice",
                InputDeviceUpdate(id="dev", inputs=[]),
                {"id": "other", "inputs": []},
                "id",
            ),
            (
                "setOutputDevice",
                OutputDeviceUpdate(id="dev"),
                {"outputDevice": {"id": "other"}},
                "id",
            ),
            (
                "setOutputDevice",
                SetOutputDeviceParams(main_output=MainOutput("dev", "a")),
                {"outputDeviceId": "dev", "outputId": "b"},
                "outputId",
            ),
        ):
            with self.subTest(method=method):
                self.port.call.return_value = result
                with self.assertRaisesRegex(ContractError, f"{method} result.*{field}"):
                    await self.protocol.call(DynamicMethod(method), params)

    async def test_result_is_checked_against_request_snapshot(self) -> None:
        update = ChannelUpdate(id="mic", is_muted=True)

        async def change_request(*args: object, **kwargs: object) -> JsonValue:
            update.id = "game"
            return {"id": "mic", "isMuted": False}

        self.port.call.side_effect = change_request
        self.assertEqual(
            await self.protocol.call("setChannel", update),
            ChannelUpdate(id="mic", is_muted=False),
        )

    async def test_conflicting_mix_aliases_in_a_reply_or_notification(self) -> None:
        data: JsonValue = {"id": "mic", "mixes": [{"id": "one", "mixId": "two"}]}
        self.port.call.return_value = data
        update = ChannelUpdate("mic", mixes=[ChannelMixUpdate(id="one")])
        with self.assertRaisesRegex(ContractError, "setChannel result.*mixId"):
            await self.protocol.call("setChannel", update)
        self.port.next_notification.return_value = Notification(
            1, "channelChanged", data
        )
        with self.assertRaisesRegex(ContractError, "channelChanged params.*mixId"):
            await self.protocol.next_notification()

    async def test_nested_targets_match_by_id_across_wire_shapes(self) -> None:
        update = ChannelUpdate(
            id="mic", mixes=[ChannelMixUpdate(id="a"), ChannelMixUpdate(id="b")]
        )
        self.port.call.return_value = {
            "id": "mic",
            "mixes": [{"mixId": "b"}, {"id": "a", "level": 0.9}],
        }
        returned = await self.protocol.port.call("setChannel", update)
        self.assertEqual(
            returned.mixes,
            [ChannelMixUpdate(mix_id="b"), ChannelMixUpdate(id="a", level=0.9)],
        )
        self.port.call.return_value = {"id": "mic", "mixes": [{"mixId": "other"}]}
        with self.assertRaisesRegex(ContractError, "setChannel result.*mixes"):
            await self.protocol.port.call("setChannel", update)

        device = OutputDeviceUpdate(id="dev", outputs=[OutputUpdate(id="speakers")])
        self.port.call.return_value = device.to_dict()
        self.assertEqual(
            await self.protocol.call(
                "setOutputDevice", SetOutputDeviceParams(output_device=device)
            ),
            device,
        )
        self.port.call.return_value = {
            "outputDevice": {"id": "dev", "outputs": [{"id": "other"}]}
        }
        with self.assertRaisesRegex(ContractError, "setOutputDevice result.*outputs"):
            await self.protocol.call("setOutputDevice", device)

        self.port.call.return_value = {"id": "dev", "inputs": [{"id": "other"}]}
        with self.assertRaisesRegex(ContractError, "setInputDevice result.*inputs"):
            await self.protocol.call(
                "setInputDevice",
                InputDeviceUpdate(id="dev", inputs=[InputUpdate(id="mic")]),
            )

    async def test_probe_and_metadata_reads_reject_the_same_invalid_data(self) -> None:
        invalid: list[JsonValue] = [
            {"appID": "other", "interfaceRevision": 3},
            {"appID": "EWL", "interfaceRevision": 0},
            {"appID": "EWL", "interfaceRevision": "00"},
            {"appID": "EWL", "interfaceRevision": "1_0"},
            {"appID": "EWL", "interfaceRevision": "invalid"},
            {"appID": "EWL", "interfaceRevision": 3, "build": "5259"},
        ]
        for data in invalid:
            with self.subTest(data=data):
                with self.assertRaises(ValueError):
                    WAVE_LINK_PROBE.validate(data)
                self.port.call.return_value = data
                with self.assertRaisesRegex(ContractError, "getApplicationInfo result"):
                    await self.protocol.call("getApplicationInfo")

    async def test_application_plugin_and_app_routing_contracts(self) -> None:
        self.port.call.return_value = {"appID": "EWL", "interfaceRevision": "2"}
        self.assertEqual(
            await self.protocol.call("getApplicationInfo"),
            ApplicationInfo(app_id="EWL", interface_revision="2"),
        )
        self.port.call.assert_awaited_with("getApplicationInfo", None, timeout=None)

        self.port.call.return_value = {}
        self.assertEqual(
            await self.protocol.call(
                "setPluginInfo", SetPluginInfoParams(connected_devices=["SD", "SDPlus"])
            ),
            PluginInfoResult(),
        )
        self.port.call.assert_awaited_with(
            "setPluginInfo", {"connectedDevices": ["SD", "SDPlus"]}, timeout=None
        )

        self.port.call.return_value = {"id": "game", "name": "Game"}
        self.assertEqual(
            await self.protocol.call(
                "addToChannel", AddToChannelParams(app_id="app", channel_id="game")
            ),
            Channel(id="game", name="Game"),
        )
        self.port.call.assert_awaited_with(
            "addToChannel", {"appId": "app", "channelId": "game"}, timeout=None
        )

    async def test_getters_and_full_notifications_decode_the_same_data(self) -> None:
        cases: tuple[tuple[str, str, JsonValue, WaveLinkEvent], ...] = (
            (
                "getChannels",
                "channelsChanged",
                {"channels": [{"id": "mic", "isMuted": False}]},
                [Channel(id="mic", is_muted=False)],
            ),
            (
                "getMixes",
                "mixesChanged",
                {"mixes": [{"id": "stream"}]},
                [Mix(id="stream")],
            ),
            (
                "getInputDevices",
                "inputDevicesChanged",
                {"inputDevices": [{"id": "dev", "inputs": [{"id": "mic"}]}]},
                [InputDevice(id="dev", inputs=[Input(id="mic")])],
            ),
            (
                "getOutputDevices",
                "outputDevicesChanged",
                {
                    "mainOutput": {"outputDeviceId": "dev", "outputId": "out"},
                    "outputDevices": [{"id": "dev"}],
                },
                OutputDevices(MainOutput("dev", "out"), [OutputDevice(id="dev")]),
            ),
            (
                "getRemoteMixers",
                "remoteMixersChanged",
                {
                    "remoteMixers": [
                        {
                            "id": "remote:studio",
                            "name": "Studio",
                            "channels": [
                                {
                                    "id": "remote:studio:mic",
                                    "mixes": [{"id": "remote:studio:main"}],
                                }
                            ],
                            "mixes": [{"id": "remote:studio:main"}],
                        }
                    ]
                },
                [
                    RemoteMixer(
                        "remote:studio",
                        "Studio",
                        channels=[
                            Channel(
                                "remote:studio:mic",
                                mixes=[ChannelMix("remote:studio:main")],
                            )
                        ],
                        mixes=[Mix("remote:studio:main")],
                    )
                ],
            ),
            (
                "getSoundCategories",
                "soundCategoriesChanged",
                {"categories": [{"id": "fx", "name": "Effects"}]},
                [SoundCategory("fx", "Effects")],
            ),
            (
                "getSounds",
                "soundsChanged",
                {
                    "sounds": [
                        {
                            "id": "bell",
                            "friendlyName": "Bell",
                            "categoryId": "fx",
                            "image": {"imgData": "QUJD", "isUserImage": False},
                            "isPlaying": True,
                            "progress": 0.25,
                            "future": [1],
                        }
                    ]
                },
                [
                    Sound(
                        "bell",
                        "Bell",
                        "fx",
                        SoundImage("QUJD", False),
                        True,
                        0.25,
                        extra={"future": [1]},
                    )
                ],
            ),
            (
                "getWindowMode",
                "windowModeChanged",
                {"windowMode": "horizontalCompact", "settings": {"mixId": "main"}},
                WindowMode("horizontalCompact", WindowModeSettings("main")),
            ),
        )
        for method, event, data, expected in cases:
            with self.subTest(method=method):
                self.port.call.return_value = data
                result = await self.protocol.call(DynamicMethod(method))
                self.assertEqual(result, expected)
                self.assertEqual(encode_result(method, result), data)
                self.port.call.assert_awaited_with(method, None, timeout=None)
                self.port.next_notification.return_value = Notification(1, event, data)
                self.assertEqual(
                    (await self.protocol.next_notification()).event, expected
                )

    def test_gateway_handles_empty_collections_and_unregistered_json(self) -> None:
        self.assertEqual(encode_result("getSoundCategories", []), {"categories": []})
        empty: tuple[JsonValue, ...] = (None, {}, [])
        for params in empty:
            self.assertIsNone(decode_params("getChannels", params))
        with self.assertRaises(WaveLinkSchemaError):
            decode_params("getChannels", {"extra": True})
        with self.assertRaises(WaveLinkSchemaError):
            decode_params("setChannel", {"level": "loud"})
        with self.assertRaises(WaveLinkSchemaError):
            decode_params("setMix", [])
        raw: JsonValue = [True, {"nested": None}]
        self.assertEqual(decode_params("custom", raw), raw)
        self.assertEqual(encode_result("custom", raw), raw)

    async def test_sound_changes_distinguish_omitted_and_cleared_category(self) -> None:
        patches: list[dict[str, JsonValue]] = [
            {"id": "bell", "progress": 0},
            {"id": "bell", "categoryId": None},
        ]
        for data in patches:
            self.port.next_notification.return_value = Notification(
                1, "soundChanged", data
            )
            sound = (await self.protocol.next_notification()).event
            assert isinstance(sound, Sound)
            self.assertEqual(sound.has_category_id, "categoryId" in data)
            self.assertEqual(sound.to_dict(), data)

    async def test_device_metadata_is_validated_and_round_trips(self) -> None:
        device: dict[str, JsonValue] = {
            "id": "dev",
            "inputs": [
                {
                    "id": "mic",
                    "gain": {"value": 0.8, "unit": "percent"},
                    "micPcMix": {"value": 0.6, "stepSize": 0.1},
                }
            ],
        }
        self.port.call.return_value = {"inputDevices": [device]}
        inputs = await self.protocol.call("getInputDevices")
        self.assertEqual(inputs[0].to_dict(), device)
        outputs: dict[str, JsonValue] = {
            "mainOutput": {"outputDeviceId": "dev", "outputId": "phones"},
            "outputDevices": [
                {"id": "dev", "outputs": [{"id": "phones", "supportsMute": False}]}
            ],
        }
        self.port.call.return_value = outputs
        self.assertEqual(
            (await self.protocol.call("getOutputDevices")).to_dict(), outputs
        )
        for field, event in (
            (
                "unit",
                Notification(
                    1,
                    "inputDeviceChanged",
                    {
                        "id": "dev",
                        "inputs": [{"id": "mic", "gain": {"value": 0, "unit": 1}}],
                    },
                ),
            ),
            (
                "stepSize",
                Notification(
                    1,
                    "inputDevicesChanged",
                    {
                        "inputDevices": [
                            {
                                "id": "dev",
                                "inputs": [
                                    {
                                        "id": "mic",
                                        "micPcMix": {"value": 0, "stepSize": True},
                                    }
                                ],
                            }
                        ]
                    },
                ),
            ),
            (
                "supportsMute",
                Notification(
                    1,
                    "outputDeviceChanged",
                    {"id": "dev", "outputs": [{"id": "out", "supportsMute": 0}]},
                ),
            ),
        ):
            self.port.next_notification.return_value = event
            with (
                self.subTest(field=field),
                self.assertRaisesRegex(ContractError, field),
            ):
                await self.protocol.next_notification()
        update = InputDeviceUpdate(
            "dev", [InputUpdate("mic", gain=LevelValue(1, extra={"unit": 3}))]
        )
        self.port.call.reset_mock()
        with self.assertRaisesRegex(ContractError, "setInputDevice params.*unit"):
            await self.protocol.call("setInputDevice", update)
        self.port.call.assert_not_awaited()

    async def test_soundboard_and_window_commands(self) -> None:
        self.port.call.return_value = {}
        result = await self.protocol.call("triggerSound", TriggerSoundParams("bell"))
        assert_type(result, CommandResult)
        self.assertEqual(result, CommandResult())
        self.port.call.assert_awaited_with("triggerSound", {"id": "bell"}, timeout=None)
        mode = WindowMode("compacted", WindowModeSettings("main"))
        self.assertEqual(
            await self.protocol.call("setWindowMode", mode), CommandResult()
        )
        self.port.call.assert_awaited_with(
            "setWindowMode",
            {"windowMode": "compacted", "settings": {"mixId": "main"}},
            timeout=None,
        )
        self.port.call.return_value = {"id": "bell"}
        category = "00000000-0000-0000-0000-000000000001"
        for params, wire in (
            (TriggerRandomSoundParams("all"), {"scope": "all"}),
            (TriggerRandomSoundParams("uncategorized"), {"scope": "uncategorized"}),
            (
                TriggerRandomSoundParams("category", category),
                {"scope": "category", "categoryId": category},
            ),
        ):
            selected = await self.protocol.call("triggerRandomSound", params)
            assert_type(selected, TriggerRandomSoundResult)
            self.assertEqual(selected.id, "bell")
            self.port.call.assert_awaited_with("triggerRandomSound", wire, timeout=None)

    def test_soundboard_rejects_invalid_targets(self) -> None:
        with self.assertRaisesRegex(WaveLinkSchemaError, "id"):
            TriggerSoundParams(" ")
        for payload in (
            {"scope": "other"},
            {"scope": "category"},
            {"scope": "category", "categoryId": "not-a-guid"},
            {"scope": "uncategorized", "categoryId": "fx"},
        ):
            with self.subTest(payload=payload), self.assertRaises(WaveLinkSchemaError):
                TriggerRandomSoundParams.from_dict(payload)

    async def test_mix_input_and_output_updates_support_known_shapes(self) -> None:
        main_output = MainOutput(output_device_id="dev", output_id="")
        output = OutputDeviceUpdate(
            id="dev", outputs=[OutputUpdate(id="out", mix_id="")]
        )
        for method, update, payload in (
            (
                "setMix",
                MixUpdate(id="mix", is_muted=False),
                {"id": "mix", "isMuted": False},
            ),
            (
                "setInputDevice",
                InputDeviceUpdate(
                    id="dev", inputs=[InputUpdate(id="mic", gain=LevelValue(0.5))]
                ),
                {"id": "dev", "inputs": [{"id": "mic", "gain": {"value": 0.5}}]},
            ),
            (
                "setOutputDevice",
                SetOutputDeviceParams(main_output=main_output),
                {"mainOutput": {"outputDeviceId": "dev", "outputId": ""}},
            ),
            (
                "setOutputDevice",
                SetOutputDeviceParams(output_device=output),
                {
                    "outputDevice": {
                        "id": "dev",
                        "outputs": [{"id": "out", "mixId": ""}],
                    }
                },
            ),
            ("setOutputDevice", main_output, {"outputDeviceId": "dev", "outputId": ""}),
            (
                "setOutputDevice",
                output,
                {"id": "dev", "outputs": [{"id": "out", "mixId": ""}]},
            ),
        ):
            with self.subTest(update=update):
                self.port.call.return_value = payload
                self.assertEqual(decode_params(method, update.to_dict()), update)
                self.assertEqual(
                    await self.protocol.call(DynamicMethod(method), update), update
                )
                self.port.call.assert_awaited_with(method, payload, timeout=None)

    async def test_subscription_checks_all_requested_fields(self) -> None:
        update = SubscriptionUpdate(
            focused_app_changed=FocusedAppSubscription(is_enabled=True),
            level_meter_changed=LevelMeterSubscription(
                type="input", id="dev", is_enabled=False, sub_id="mic"
            ),
        )
        payload = {
            "focusedAppChanged": {"isEnabled": True},
            "levelMeterChanged": {
                "type": "input",
                "id": "dev",
                "isEnabled": False,
                "subId": "mic",
            },
        }
        self.port.call.return_value = payload
        self.assertEqual(await self.protocol.call("setSubscription", update), update)
        self.port.call.assert_awaited_with("setSubscription", payload, timeout=None)
        self.port.call.return_value = {"focusedAppChanged": {"isEnabled": True}}
        with self.assertRaisesRegex(
            ContractError, "setSubscription.*levelMeterChanged"
        ):
            await self.protocol.call("setSubscription", update)

    async def test_subscription_rejects_a_different_meter_or_enabled_state(
        self,
    ) -> None:
        update = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription(
                type="input", id="dev", is_enabled=True, sub_id="mic"
            ),
            focused_app_changed=FocusedAppSubscription(is_enabled=False),
        )
        for key, value in (
            ("id", "other"),
            ("type", "mix"),
            ("subId", "other"),
            ("subId", None),
            ("isEnabled", False),
        ):
            reply = update.to_dict()
            meter = reply["levelMeterChanged"]
            assert isinstance(meter, dict)
            if value is None:
                del meter[key]
            else:
                meter[key] = value
            self.port.call.return_value = reply
            with (
                self.subTest(key=key, value=value),
                self.assertRaisesRegex(
                    ContractError, f"setSubscription result.*levelMeterChanged[.]{key}"
                ),
            ):
                await self.protocol.call("setSubscription", update)
        reply = update.to_dict()
        reply["focusedAppChanged"] = {"isEnabled": True}
        self.port.call.return_value = reply
        with self.assertRaisesRegex(ContractError, "focusedAppChanged[.]isEnabled"):
            await self.protocol.call("setSubscription", update)

    async def test_notification_preserves_raw_params_and_partial_model(self) -> None:
        params: JsonValue = {"id": "mic", "level": 0.8, "newField": [1]}
        self.port.next_notification.return_value = Notification(
            7, "channelChanged", params
        )
        message = await self.protocol.next_notification()
        self.assertEqual((message.connection_id, message.method), (7, "channelChanged"))
        self.assertIs(message.params, params)
        self.assertEqual(
            message.event, Channel(id="mic", level=0.8, extra={"newField": [1]})
        )
        assert isinstance(message.event, Channel)
        message.event.extra.clear()
        self.assertEqual(message.params, {"id": "mic", "level": 0.8, "newField": [1]})

    async def test_device_mix_and_subscription_notifications(self) -> None:
        cases: tuple[tuple[str, JsonValue, WaveLinkEvent], ...] = (
            ("mixChanged", {"id": "stream", "level": 0}, Mix(id="stream", level=0)),
            ("inputDeviceChanged", {"id": "dev"}, InputDevice(id="dev")),
            ("outputDeviceChanged", {"id": "dev"}, OutputDevice(id="dev")),
            (
                "focusedAppChanged",
                {"id": "app", "channel": {"id": "game"}},
                FocusedAppChanged(id="app", channel=FocusedAppChannel(id="game")),
            ),
            (
                "levelMeterChanged",
                {
                    "inputDevices": [
                        {"id": "dev", "subId": "mic", "levelLeftPercentage": 25}
                    ]
                },
                LevelMeterChanged(
                    input_devices=[
                        MeterEntry(id="dev", sub_id="mic", level_left_percentage=25)
                    ]
                ),
            ),
            (
                "createProfileRequested",
                {"deviceType": "SD", "mixes": ["stream"]},
                CreateProfileRequested(device_type="SD", mixes=["stream"]),
            ),
        )
        for method, params, expected in cases:
            with self.subTest(method=method):
                self.port.next_notification.return_value = Notification(
                    4, method, params
                )
                self.assertEqual(
                    (await self.protocol.next_notification()).event, expected
                )

    async def test_invalid_notification_preserves_raw_data_and_next_read(self) -> None:
        invalid = Notification(2, "channelChanged", {"id": "mic", "isMuted": 1})
        self.port.next_notification.side_effect = [
            invalid,
            Notification(2, "channelsChanged", {"channels": []}),
        ]
        with self.assertRaisesRegex(ContractError, "channelChanged.*isMuted") as caught:
            await self.protocol.next_notification()
        self.assertIs(caught.exception.notification, invalid)
        self.assertEqual((await self.protocol.next_notification()).event, [])

    async def test_focused_app_accepts_and_validates_a_complete_channel(self) -> None:
        data: dict[str, JsonValue] = {
            "id": "app",
            "channel": {"id": "music", "mixes": [{"id": "main", "level": 0.2}]},
        }
        self.port.next_notification.return_value = Notification(
            1, "focusedAppChanged", data
        )
        event = (await self.protocol.next_notification()).event
        assert isinstance(event, FocusedAppChanged)
        self.assertEqual(event.to_dict(), data)
        data["channel"] = {"id": "music", "mixes": [{"level": 0.3}]}
        with self.assertRaisesRegex(ContractError, "focusedAppChanged.*ChannelMix"):
            await self.protocol.next_notification()

    async def test_unregistered_calls_and_notifications_keep_raw_json(self) -> None:
        params: JsonValue = [True, {"nested": None}]
        self.port.call.return_value = None
        self.assertIsNone(
            await self.protocol.call(DynamicMethod("custom"), params, timeout=2)
        )
        self.port.call.assert_awaited_once_with("custom", params, timeout=2)
        self.port.next_notification.return_value = Notification(3, "custom", params)
        message = await self.protocol.next_notification()
        self.assertEqual((message.connection_id, message.method), (3, "custom"))
        self.assertIs(message.params, params)
        self.assertIsNone(message.event)

    async def test_session_events_are_forwarded_unchanged(self) -> None:
        for event in (
            Connected(1, "local", {"appID": "EWL", "interfaceRevision": 1}),
            Disconnected(1, "lost", 3),
            ConnectionFailed("offline"),
        ):
            self.port.next_session_event.return_value = event
            self.assertIs(await self.protocol.next_session_event(), event)

    async def test_messaging_failures_are_not_translated_or_retried(self) -> None:
        error = RpcError(
            Request(7, 42, "setChannel"), {"code": -32602, "message": "invalid"}
        )
        for exc in (
            error,
            TimeoutError(),
            MessagingStopped(),
            asyncio.CancelledError(),
        ):
            self.port.call.reset_mock()
            self.port.call.side_effect = exc
            with self.subTest(exc=exc), self.assertRaises(type(exc)) as caught:
                await self.protocol.call("setChannel", ChannelUpdate(id="mic"))
            self.assertIs(caught.exception, exc)
            self.port.call.assert_awaited_once()


class ProtocolMessagingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.outgoing: asyncio.Queue[Request] = asyncio.Queue()
        self.incoming: asyncio.Queue[Incoming] = asyncio.Queue()
        self.sessions: asyncio.Queue[SessionEvent] = asyncio.Queue()
        messaging = Messaging(
            TransportPorts(self.outgoing, self.incoming, asyncio.Queue(), self.sessions)
        )
        self.addAsyncCleanup(messaging.stop)
        self.protocol = Protocol(messaging.port)
        messaging.start()

    async def test_old_restore_cannot_send_after_a_new_connection_is_consumed(
        self,
    ) -> None:
        port = self.protocol.port
        subscription = SubscriptionUpdate(
            focused_app_changed=FocusedAppSubscription(is_enabled=True)
        )
        async with asyncio.timeout(2):
            await self.sessions.put(Connected(1, "local", None))
            first = await port.next_session_event()
            assert isinstance(first, Connected)
            await self.sessions.put(Disconnected(1, "lost", 0))
            await self.sessions.put(Connected(2, "local", None))
            self.assertIsInstance(await port.next_session_event(), Disconnected)
            second = await port.next_session_event()
            assert isinstance(second, Connected)
            with self.assertRaises(ConnectionError):
                await port.call(
                    "setSubscription",
                    subscription,
                    expected_connection_id=first.connection_id,
                )
            self.assertTrue(self.outgoing.empty())
            restore = asyncio.create_task(
                port.call(
                    "setSubscription",
                    subscription,
                    expected_connection_id=second.connection_id,
                )
            )
            request = await self.outgoing.get()
            self.assertEqual(request.connection_id, 2)
            self.assertEqual(request.params, subscription.to_dict())
            await self.incoming.put(Response(2, request.request_id, request.params))
            self.assertEqual(await restore, subscription)

    async def test_concurrent_calls_decode_replies_in_reverse_order(self) -> None:
        protocol = self.protocol
        async with asyncio.timeout(2):
            await self.sessions.put(Connected(7, "local", None))
            await protocol.next_session_event()
            read = asyncio.create_task(protocol.call("getChannels"))
            first = await self.outgoing.get()
            update = ChannelUpdate(id="mic", is_muted=True)
            write = asyncio.create_task(protocol.call("setChannel", update))
            second = await self.outgoing.get()
            await self.incoming.put(Response(7, second.request_id, second.params))
            self.assertEqual(await write, update)
            self.assertFalse(read.done())
            await self.incoming.put(
                Response(7, first.request_id, {"channels": [{"id": "a"}]})
            )
            self.assertEqual(await read, [Channel(id="a")])
