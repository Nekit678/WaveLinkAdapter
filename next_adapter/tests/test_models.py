from __future__ import annotations

import unittest
from dataclasses import replace

from next_adapter.protocol.models import (
    ApplicationInfo,
    Channel,
    ChannelMix,
    ChannelMixUpdate,
    ChannelUpdate,
    FocusedAppChanged,
    Input,
    InputDevice,
    JsonValue,
    LevelValue,
    Output,
    SetOutputDeviceParams,
    Sound,
    SubscriptionUpdate,
    WaveLinkSchemaError,
)


class ModelTests(unittest.TestCase):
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
