from __future__ import annotations

import unittest
from dataclasses import dataclass, replace

from wavelink_adapter import (
    ApplicationInfo,
    Channel,
    ChannelMix,
    ChannelMixUpdate,
    ChannelUpdate,
    Effect,
    FocusedAppChanged,
    Input,
    InputDevice,
    JsonModel,
    JsonValue,
    LevelValue,
    Output,
    SetOutputDeviceParams,
    Sound,
    SubscriptionUpdate,
    WaveLinkSchemaError,
)


class ModelTests(unittest.TestCase):
    def test_custom_model_validates_and_round_trips_typed_dictionaries(self) -> None:
        @dataclass
        class Extension(JsonModel):
            labels: dict[str, str]
            channels: dict[str, Channel] | None = None

        labels = {"mic": "Microphone"}
        extension = Extension(labels, {"mic": Channel("mic")})
        labels.clear()
        payload = {"labels": {"mic": "Microphone"}, "channels": {"mic": {"id": "mic"}}}
        self.assertEqual(extension.to_dict(), payload)
        self.assertEqual(Extension.from_dict(payload), extension)
        with self.assertRaisesRegex(WaveLinkSchemaError, r"labels\.mic"):
            Extension.from_dict({"labels": {"mic": 1}})
        with self.assertRaisesRegex(WaveLinkSchemaError, "labels"):
            Extension.from_dict({"labels": {1: "not a string key"}})
        with self.assertRaisesRegex(WaveLinkSchemaError, "labels"):
            Extension.from_dict({"labels": []})
        assert extension.channels is not None
        extension.channels["mic"].level = float("nan")
        with self.assertRaisesRegex(WaveLinkSchemaError, r"channels\.mic\.level"):
            extension.to_dict()

    def test_revision_three_metadata_and_extensions_round_trip(self) -> None:
        entry: dict[str, JsonValue] = {"threshold": 0.4}
        gain = LevelValue(1, unit="percent", look_up_table=[entry])
        control = Input("mic", gain=gain, mic_pc_mix=LevelValue(0, step_size=0.1))
        device = InputDevice("usb", inputs=[control])
        entry["threshold"] = 0.9
        payload = {
            "id": "usb",
            "inputs": [
                {
                    "id": "mic",
                    "gain": {
                        "value": 1,
                        "unit": "percent",
                        "lookUpTable": [{"threshold": 0.4}],
                    },
                    "micPcMix": {"value": 0, "stepSize": 0.1},
                }
            ],
        }
        self.assertEqual(device.to_dict(), payload)
        self.assertEqual(InputDevice.from_dict(payload), device)
        self.assertEqual(
            Output.from_dict({"id": "out", "supportsMute": False}),
            Output("out", supports_mute=False),
        )

    def test_scalar_types_and_wire_field_overrides(self) -> None:
        for revision in ("3", 3):
            data = {"appID": "EWL", "interfaceRevision": revision}
            self.assertEqual(ApplicationInfo.from_dict(data).to_dict(), data)
        with self.assertRaisesRegex(WaveLinkSchemaError, "interfaceRevision"):
            ApplicationInfo.from_dict({"appID": "EWL", "interfaceRevision": True})
        for invalid in (True, float("inf"), float("nan"), 10**500):
            with (
                self.subTest(value=invalid),
                self.assertRaisesRegex(WaveLinkSchemaError, "level"),
            ):
                Channel("mic", level=invalid)

    def test_focused_channel_is_fully_typed(self) -> None:
        data = {"id": "app", "channel": {"id": "game", "mixes": [{"id": "main"}]}}
        event = FocusedAppChanged.from_dict(data)
        assert event.channel is not None
        self.assertEqual(event.channel.mixes, [ChannelMix(id="main")])
        self.assertEqual(event.to_dict(), data)

    def test_mix_aliases_must_agree_on_the_target(self) -> None:
        for model in (ChannelMix, ChannelMixUpdate):
            with self.subTest(model=model):
                target = model(id="one", mix_id="one")
                self.assertEqual(target.identifier, "one")
                target.mix_id = "two"
                with self.assertRaisesRegex(WaveLinkSchemaError, "mixId"):
                    target.to_dict()

    def test_sound_category_reset_survives_comparison_and_replace(self) -> None:
        cleared = Sound.from_dict({"id": "bell", "categoryId": None})
        omitted = Sound.from_dict({"id": "bell"})
        self.assertNotEqual(cleared, omitted)
        self.assertEqual(
            replace(cleared, progress=0.2).to_dict(),
            {"id": "bell", "categoryId": None, "progress": 0.2},
        )
        self.assertEqual(replace(omitted).to_dict(), {"id": "bell"})
        self.assertEqual(
            replace(cleared, category_id="fx"), Sound("bell", category_id="fx")
        )
        cleared.category_id = "fx"
        self.assertEqual(cleared, Sound("bell", category_id="fx"))

    def test_unknown_fields_are_detached_and_checked_recursively(self) -> None:
        values = [1]
        item = Channel.from_dict({"id": "mic", "future": {"values": values}})
        values.append(2)
        emitted = item.to_dict()["future"]
        assert isinstance(emitted, dict)
        emitted.clear()
        self.assertEqual(item.extra, {"future": {"values": [1]}})
        item.extra["future"] = [float("nan")]
        with self.assertRaisesRegex(WaveLinkSchemaError, r"future\[0\]"):
            item.to_dict()

    def test_extension_depth_counts_both_lists_and_objects(self) -> None:
        value: JsonValue = "leaf"
        for _ in range(32):
            value = {"items": [value]}
        channel = Channel("mic", extra={"future": value})
        self.assertEqual(channel.to_dict()["future"], value)
        with self.assertRaisesRegex(WaveLinkSchemaError, "nesting limit"):
            Channel("mic", extra={"future": [value]})

    def test_nested_updates_revalidate_mutations_and_reject_shadow_fields(self) -> None:
        target = ChannelMixUpdate("main", level=0.2)
        update = ChannelUpdate("mic", mixes=[target])
        target.level = float("nan")
        with self.assertRaisesRegex(WaveLinkSchemaError, r"mixes\[0\]\.level"):
            update.to_dict()
        target.level = 0.2
        target.extra["isMuted"] = False
        with self.assertRaisesRegex(WaveLinkSchemaError, r"mixes\[0\]\.isMuted"):
            update.to_dict()

    def test_empty_updates_require_a_target(self) -> None:
        for model in (ChannelMixUpdate, SetOutputDeviceParams, SubscriptionUpdate):
            with self.subTest(model=model), self.assertRaises(WaveLinkSchemaError):
                model()

    def test_nested_response_supports_attributes_and_json_round_trip(self) -> None:
        raw = {
            "id": "microphone",
            "name": "Mic",
            "level": 0.75,
            "isMuted": False,
            "mixes": [{"id": "monitor", "level": 0.5}],
            "effects": [{"id": "noise-removal", "isEnabled": True}],
            "vendorField": {"revision": 3},
        }

        channel = Channel.from_dict(raw)

        self.assertEqual(channel.id, "microphone")
        self.assertEqual(channel.name, "Mic")
        assert channel.mixes is not None and channel.effects is not None
        self.assertIsInstance(channel.mixes[0], ChannelMix)
        self.assertEqual(channel.mixes[0].level, 0.5)
        self.assertIsInstance(channel.effects[0], Effect)
        self.assertTrue(channel.effects[0].is_enabled)
        self.assertEqual(channel.extra, {"vendorField": {"revision": 3}})
        self.assertEqual(channel.to_dict(), raw)

    def test_update_schema_uses_attributes_and_json_names(self) -> None:
        update = ChannelUpdate(id="channel", is_muted=True, level=0.4)

        self.assertEqual(
            update.to_dict(),
            {"id": "channel", "isMuted": True, "level": 0.4},
        )

    def test_channel_mix_accepts_id_and_mix_id_wire_shapes(self) -> None:
        current = ChannelMix.from_dict({"id": "monitor", "level": 0.5})
        documented = ChannelMix.from_dict({"mixId": "stream", "level": 0.7})

        self.assertEqual(current.identifier, "monitor")
        self.assertEqual(documented.identifier, "stream")
        self.assertEqual(current.to_dict(), {"id": "monitor", "level": 0.5})
        self.assertEqual(documented.to_dict(), {"mixId": "stream", "level": 0.7})

    def test_hardware_metadata_is_typed_and_round_trips(self) -> None:
        raw = {
            "id": "wave-device",
            "isWaveDevice": True,
            "inputs": [
                {
                    "id": "microphone",
                    "isGainLockOn": True,
                    "micPcMix": {"value": 0.25, "isInverted": True},
                    "effects": [
                        {
                            "id": "clipguard",
                            "isEnabled": True,
                            "isSupported": True,
                        }
                    ],
                }
            ],
        }

        device = InputDevice.from_dict(raw)

        self.assertTrue(device.is_wave_device)
        assert device.inputs is not None
        mic = device.inputs[0]
        self.assertTrue(mic.is_gain_lock_on)
        assert mic.mic_pc_mix is not None and mic.effects is not None
        self.assertTrue(mic.mic_pc_mix.is_inverted)
        self.assertTrue(mic.effects[0].is_supported)
        self.assertEqual(device.to_dict(), raw)

    def test_nested_schema_rejects_invalid_field_types(self) -> None:
        with self.assertRaisesRegex(WaveLinkSchemaError, r"mixes\[0\]\.level"):
            Channel.from_dict(
                {"id": "channel", "mixes": [{"id": "mix", "level": "loud"}]}
            )

        with self.assertRaisesRegex(WaveLinkSchemaError, r"id requires str"):
            Channel(id=None)  # type: ignore[arg-type]

        with self.assertRaisesRegex(WaveLinkSchemaError, r"mixes\[0\].*ChannelMix"):
            Channel(
                id="channel",
                mixes=[{"id": "mix"}],  # type: ignore[list-item]
            )
