"""Opt-in integration tests. Run explicitly with a local Wave Link 3.5 instance."""

from __future__ import annotations

import asyncio
import os
import unittest
from collections import Counter
from contextlib import aclosing
from functools import partial
from time import monotonic
from uuid import uuid4

from wavelink_adapter import WaveLinkAdapter
from wavelink_adapter.api import (
    CommandResult,
    LevelMeterChanged,
    RestorationResult,
    Sound,
    StateSnapshot,
    WaveLinkEvent,
    WaveLinkRpcError,
)
from wavelink_adapter.protocol import NOTIFICATION_REGISTRY


class LiveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        adapter = WaveLinkAdapter()
        self.api = adapter.api
        self.events: Counter[str] = Counter()
        self.received = {name: asyncio.Event() for name in NOTIFICATION_REGISTRY}
        self.meter_targets: set[tuple[str, str]] = set()
        self.sample = asyncio.Event()
        self.last_meter: float | None = None
        self.longest_gap = 0.0
        for name in NOTIFICATION_REGISTRY:
            self.api.on_typed(name, partial(self.record, name))
        await self.enterAsyncContext(adapter)
        self.session = await self.api.wait_until_ready(timeout=15)
        info = await self.api.get_application_info()
        self.assertEqual(info.app_id, "EWL")
        self.assertIn(info.interface_revision, (3, "3"))
        self.assertRegex(info.version or "", r"^3\.5(?:\.|$)")
        self.assertEqual(self.api.snapshot.application_info, info)

    def record(self, name: str, event: WaveLinkEvent) -> None:
        self.events[name] += 1
        self.received[name].set()
        if not isinstance(event, LevelMeterChanged):
            return
        groups = (
            ("channel", event.channels),
            ("mix", event.mixes),
            ("input", event.input_devices),
            ("output", event.output_devices),
        )
        for kind, entries in groups:
            if any((kind, e.id) in self.meter_targets for e in entries or ()):
                now = monotonic()
                if self.last_meter is not None:
                    self.longest_gap = max(self.longest_gap, now - self.last_meter)
                self.last_meter = now
                self.sample.set()
                break

    async def check_mixer(self) -> None:
        channels, mixes, inputs, outputs = await asyncio.gather(
            self.api.get_channels(),
            self.api.get_mixes(),
            self.api.get_input_devices(),
            self.api.get_output_devices(),
        )
        snapshot = self.api.snapshot
        # Avoid dumping application names, device IDs or artwork on a mismatch.
        self.assertTrue(snapshot.channels == tuple(channels), "channels")
        self.assertTrue(snapshot.mixes == tuple(mixes), "mixes")
        self.assertTrue(snapshot.input_devices == tuple(inputs), "input devices")
        self.assertTrue(
            snapshot.output_devices == tuple(outputs.output_devices), "output devices"
        )
        self.assertTrue(snapshot.main_output == outputs.main_output, "main output")

    async def test_reads_and_cache(self) -> None:
        await self.check_mixer()
        remote, sounds, categories, mode = await asyncio.gather(
            self.api.get_remote_mixers(),
            self.api.get_sounds(),
            self.api.get_sound_categories(),
            self.api.get_window_mode(),
        )
        snapshot = self.api.snapshot
        self.assertTrue(snapshot.remote_mixers == tuple(remote), "remote mixers")
        self.assertTrue(snapshot.sounds == tuple(sounds), "sounds")
        self.assertTrue(snapshot.sound_categories == tuple(categories), "categories")
        self.assertTrue(snapshot.window_mode == mode, "window mode")

    @unittest.skipUnless(os.getenv("WAVELINK_WRITES") == "1", "set WAVELINK_WRITES=1")
    async def test_reapply_settings(self) -> None:
        api = self.api
        await self.check_mixer()
        before = api.snapshot
        self.assertTrue(
            before.channels and before.mixes, "configure channels and mixes"
        )
        channel, mix = before.channels[0], before.mixes[0]
        self.assertIsNotNone(channel.is_muted)
        self.assertIsNotNone(mix.is_muted)
        inputs = [
            (d, i)
            for d in before.input_devices
            for i in d.inputs or ()
            if i.is_muted is not None
        ]
        outputs = [
            (d, o)
            for d in before.output_devices
            for o in d.outputs or ()
            if o.is_muted is not None and o.supports_mute is not False
        ]
        self.assertTrue(
            inputs and outputs, "configure inputs and outputs with mute controls"
        )
        assigned = [c for c in before.channels if c.apps and c.type == "Software"]
        self.assertTrue(assigned, "assign an application to a software channel")
        source, mic = inputs[0]
        destination, output = outputs[0]
        await api.set_channel_mute(channel.id, bool(channel.is_muted))
        await api.set_mix_mute(mix.id, bool(mix.is_muted))
        await api.set_input_mute(source.id, mic.id, bool(mic.is_muted))
        await api.set_output_mute(destination.id, output.id, bool(output.is_muted))
        mode = await api.get_window_mode()
        self.assertEqual(await api.set_window_mode(mode), CommandResult())
        self.assertTrue(await api.get_window_mode() == mode)

        # Wave Link moves a reassigned app to the end of the list.
        target = assigned[0]
        assert target.apps
        result = await api.add_to_channel(target.apps[-1].id, target.id)
        self.assertTrue(result.apps == target.apps, "application order changed")
        await self.check_mixer()
        after = api.snapshot
        self.assertTrue(before.channels == after.channels, "channels changed")
        self.assertTrue(before.mixes == after.mixes, "mixes changed")
        self.assertTrue(before.input_devices == after.input_devices, "inputs changed")
        self.assertTrue(
            before.output_devices == after.output_devices, "outputs changed"
        )
        self.assertTrue(before.main_output == after.main_output, "main output changed")

    async def subscribe(
        self, *, stream_deck: bool = False
    ) -> tuple[RestorationResult, ...]:
        await self.api.set_plugin_info(["SD"] if stream_deck else [])
        await self.api.subscribe_focused_app()
        targets = await self.api.subscribe_all_level_meters()
        expected = [
            RestorationResult("setPluginInfo"),
            RestorationResult("focusedAppChanged"),
        ]
        for updates in targets.values():
            for update in updates:
                meter = update.level_meter_changed
                assert meter is not None
                self.meter_targets.add((meter.type, meter.id))
                expected.append(
                    RestorationResult(
                        "levelMeterChanged", meter.type, meter.id, meter.sub_id
                    )
                )
        self.assertGreater(len(expected), 2, "configure at least one local meter")
        return tuple(expected)

    async def check_streams(self) -> None:
        async with asyncio.timeout(10):
            await self.sample.wait()
            await self.received["focusedAppChanged"].wait()
        snapshot = self.api.snapshot
        self.assertIsNotNone(snapshot.focused_app)
        self.assertIsNotNone(snapshot.level_meters)

    async def test_subscriptions(self) -> None:
        await self.subscribe()
        await self.check_streams()

    @unittest.skipUnless(os.getenv("WAVELINK_RESTART") == "1", "set WAVELINK_RESTART=1")
    async def test_restart(self) -> None:
        expected = await self.subscribe()
        await self.check_streams()
        before = self.api.snapshot
        async with (
            aclosing(self.api.stream_sessions()) as sessions,
            asyncio.timeout(120),
        ):
            self.assertEqual(await anext(sessions), self.session)
            print("Restart Wave Link now (120s timeout).", flush=True)
            lost = await anext(sessions)
            self.assertEqual(lost.phase, "disconnected")
            self.assertEqual(lost.connection_id, self.session.connection_id)
            self.assertTrue(self.api.snapshot == StateSnapshot(), "stale offline cache")
            self.sample.clear()
            for signal in self.received.values():
                signal.clear()
            status = await anext(sessions)
            while status.phase == "failed":
                status = await anext(sessions)
            self.assertEqual(status.phase, "restoring")
            self.assertNotEqual(status.connection_id, lost.connection_id)
            ready = await anext(sessions)
            self.assertTrue(ready.is_ready)
            self.assertEqual(ready.connection_id, status.connection_id)
            self.assertEqual(len(ready.failures), 0, "subscription recovery failed")
            self.assertTrue(ready.restoration == expected, "restored targets differ")
            self.assertTrue(
                self.api.snapshot.application_info == before.application_info
            )
            await self.check_streams()
            await self.check_mixer()
            self.assertEqual(self.api.session, ready)
            print(
                f"Restored {len(expected)} operations on connection {ready.connection_id}",
                flush=True,
            )

    @unittest.skipUnless(
        os.getenv("WAVELINK_EVENT_SECONDS"), "set WAVELINK_EVENT_SECONDS"
    )
    async def test_all_notifications(self) -> None:
        duration = int(os.environ["WAVELINK_EVENT_SECONDS"])
        self.assertGreater(duration, 0)
        await self.subscribe(stream_deck=True)
        print(f"Trigger all registered notifications within {duration}s.", flush=True)
        try:
            async with asyncio.timeout(duration):
                for signal in self.received.values():
                    await signal.wait()
        except TimeoutError:
            missing = NOTIFICATION_REGISTRY.keys() - self.events.keys()
            self.fail(f"Missing typed notifications: {sorted(missing)}")
        finally:
            print(f"Typed notifications: {dict(self.events)}", flush=True)

    async def test_missing_sound_and_category(self) -> None:
        missing = str(uuid4())
        with self.assertRaises(WaveLinkRpcError) as error:
            await self.api.trigger_sound(missing)
        self.assertEqual(
            (error.exception.method, error.exception.code), ("triggerSound", -32602)
        )
        with self.assertRaises(WaveLinkRpcError) as error:
            await self.api.trigger_random_sound("category", category_id=missing)
        self.assertEqual(
            (error.exception.method, error.exception.code),
            ("triggerRandomSound", -32602),
        )

    @unittest.skipUnless(os.getenv("WAVELINK_TEST_SOUND"), "set WAVELINK_TEST_SOUND")
    async def test_soundboard(self) -> None:
        sounds = await self.api.get_sounds()
        name = os.environ["WAVELINK_TEST_SOUND"]
        matches = [s for s in sounds if s.friendly_name == name]
        self.assertEqual(len(matches), 1, "expected one test sound with this name")
        sound = matches[0]
        category = sound.category_id
        self.assertEqual(
            sum(s.category_id == category for s in sounds),
            1,
            "isolate the test sound in its own category before random playback",
        )
        self.assertFalse(sound.is_playing)
        stopped = asyncio.Event()
        started = asyncio.Event()

        def playback(event: Sound) -> None:
            if event.id == sound.id:
                if event.is_playing:
                    started.set()
                elif started.is_set():
                    stopped.set()

        self.api.on_typed("soundChanged", playback)
        for random in (False, True):
            started.clear()
            stopped.clear()
            if random:
                result = await self.api.trigger_random_sound(
                    "category" if category else "uncategorized", category_id=category
                )
                self.assertTrue(result.id == sound.id, "unexpected random sound")
            else:
                self.assertEqual(
                    await self.api.trigger_sound(sound.id), CommandResult()
                )
            await asyncio.wait_for(stopped.wait(), timeout=10)
            cached = next(s for s in self.api.snapshot.sounds if s.id == sound.id)
            self.assertFalse(cached.is_playing)
            self.assertTrue(cached.friendly_name == name)

    @unittest.skipUnless(
        os.getenv("WAVELINK_SOAK_SECONDS"), "set WAVELINK_SOAK_SECONDS"
    )
    async def test_soak(self) -> None:
        duration = int(os.environ["WAVELINK_SOAK_SECONDS"])
        self.assertGreater(duration, 0)
        await self.subscribe()
        await self.check_streams()
        start = monotonic()
        batches = 0
        initial = self.events.copy()
        while monotonic() - start < duration:
            await self.check_mixer()
            batches += 1
            self.assertEqual(self.api.session, self.session)
            assert self.last_meter is not None
            gap = max(self.longest_gap, monotonic() - self.last_meter)
            self.assertLess(gap, 5, "meter notifications stalled")
            await asyncio.sleep(0.2)
        received = self.events - initial
        self.assertGreater(received["levelMeterChanged"], 0)
        self.assertIsNotNone(self.api.snapshot.level_meters)
        print(
            f"{monotonic() - start:.1f}s, {batches * 4} mixer reads, "
            f"{len(self.meter_targets)} meters, {dict(received)}",
            flush=True,
        )
