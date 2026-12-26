from __future__ import annotations

import asyncio
import unittest
from contextlib import aclosing
from typing import Any, assert_type, cast
from unittest.mock import AsyncMock, call

from wavelink_adapter.messaging import Messaging, MessagingPort, Notification, RpcError
from wavelink_adapter.protocol import (
    Connected,
    ConnectionFailed,
    ContractError,
    Disconnected,
    DynamicMethod,
    JsonValue,
    MessagingStopped,
    Protocol,
    ProtocolNotification,
    ProtocolPort,
    RemoteMixer,
    ResponseInfo,
    SessionEvent,
    SetPluginInfoParams,
    Sound,
    SoundCategory,
    WaveLinkEvent,
    WindowMode,
)
from wavelink_adapter.protocol.models import (
    ApplicationInfo,
    Channel,
    ChannelMixUpdate,
    ChannelUpdate,
    EffectUpdate,
    FocusedAppChanged,
    FocusedAppSubscription,
    Input,
    InputDevice,
    InputDeviceUpdate,
    InputUpdate,
    LevelMeterChanged,
    LevelMeterSubscription,
    MainOutput,
    MeterEntry,
    Mix,
    Output,
    OutputDevice,
    OutputDeviceUpdate,
    OutputUpdate,
    SetOutputDeviceParams,
    SubscriptionUpdate,
)
from wavelink_adapter.runtime import Runtime, RuntimePort, RuntimeStopped, StateSnapshot
from wavelink_adapter.transport import Incoming, Request, Response, TransportPorts


def connected(connection_id: int, revision: int = 1) -> Connected:
    probe: JsonValue = {"appID": "EWL", "interfaceRevision": revision}
    return Connected(connection_id, "local", probe)


def focused(enabled: bool = True) -> SubscriptionUpdate:
    return SubscriptionUpdate(focused_app_changed=FocusedAppSubscription(enabled))


def meter(sub_id: str | None, enabled: bool = True) -> SubscriptionUpdate:
    return SubscriptionUpdate(
        level_meter_changed=LevelMeterSubscription("input", "dev", enabled, sub_id)
    )


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.sessions: asyncio.Queue[SessionEvent] = asyncio.Queue()
        self.notifications: asyncio.Queue[Notification] = asyncio.Queue()
        self.messaging = AsyncMock(spec_set=MessagingPort)
        self.messaging.next_session_event.side_effect = self.sessions.get
        self.messaging.next_notification.side_effect = self.notifications.get
        self.runtime = Runtime(Protocol(self.messaging).port)
        self.port: RuntimePort = self.runtime.port
        self.addAsyncCleanup(self.runtime.stop)

    async def connect(self, connection_id: int = 1, revision: int = 1) -> None:
        self.runtime.start()
        if self.port.connection_id is not None:
            self.sessions.put_nowait(Disconnected(self.port.connection_id, "lost", 0))
        self.sessions.put_nowait(connected(connection_id, revision))
        async with asyncio.timeout(1):
            while self.port.connection_id != connection_id:
                await asyncio.sleep(0)
            self.assertEqual(await self.port.wait_until_ready(), connection_id)

    async def notify(
        self, method: str, params: JsonValue, connection_id: int = 1
    ) -> None:
        """Wait for the raw phase, after the cache update and all typed handlers."""
        done = asyncio.Event()

        def complete(value: JsonValue) -> None:
            done.set()

        self.port.on(method, complete)
        self.notifications.put_nowait(Notification(connection_id, method, params))
        try:
            await asyncio.wait_for(done.wait(), timeout=1)
        finally:
            self.port.off(method, complete)

    async def test_port_only_exposes_application_operations(self) -> None:
        port = self.port
        self.assertEqual(
            {name for name in dir(port) if not name.startswith("_")},
            {
                "is_ready",
                "connection_id",
                "wait_until_ready",
                "session",
                "stream_sessions",
                "call",
                "state",
                "on",
                "off",
                "on_typed",
                "off_typed",
                "stream_events",
            },
        )
        with self.assertRaises(AttributeError):
            cast(Any, port).call = AsyncMock()
        with self.assertRaises(ConnectionError):
            await port.call("getChannels")
        with self.assertRaises(ConnectionError):
            await port.wait_until_ready()
        self.runtime.start()
        self.sessions.put_nowait(ConnectionFailed("offline"))
        with self.assertRaises(TimeoutError):
            await port.wait_until_ready(timeout=0.01)
        for value in (0, -1, float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                await port.wait_until_ready(value)
        self.assertFalse(port.is_ready)
        self.assertIsNone(port.connection_id)
        self.messaging.call.assert_not_awaited()

        await self.connect()
        self.assertIs(self.runtime.port, port)
        self.assertTrue(port.is_ready)
        self.assertEqual(port.state.application_info, ApplicationInfo("EWL", 1))
        with self.assertRaises(ConnectionError):
            await port.call("getChannels", expected_connection_id=2)
        self.messaging.call.assert_not_awaited()
        self.messaging.call.return_value = {"id": "mic", "isMuted": True}
        result = await port.call(
            "setChannel", ChannelUpdate("mic", is_muted=True), timeout=1
        )
        assert_type(result, ChannelUpdate)
        self.messaging.call.assert_awaited_once_with(
            "setChannel",
            {"id": "mic", "isMuted": True},
            timeout=1,
            expected_connection_id=1,
        )
        self.assertEqual(port.state.channels, ())

    async def test_partial_channel_updates_cache_before_typed_then_raw(self) -> None:
        await self.connect()
        self.messaging.call.return_value = {
            "channels": [{"id": "mic", "name": "Mic", "level": 0.1, "future": [1]}]
        }
        channels = await self.port.call("getChannels")
        assert_type(channels, list[Channel])
        before = self.port.state
        channels[0].name = "changed by caller"
        self.port.state.channels[0].extra.clear()
        received: list[object] = []

        async def typed(event: WaveLinkEvent) -> None:
            received.extend([event, self.port.state.channels])

        self.port.on_typed("channelChanged", typed)
        self.port.on("channelChanged", received.append)
        params: JsonValue = {"id": "mic", "level": 0.8}
        await self.notify("channelChanged", params)
        expected = Channel("mic", name="Mic", level=0.8, extra={"future": [1]})
        self.assertEqual(received, [expected, (expected,), params])
        self.assertEqual(before.channels[0].level, 0.1)
        self.assertEqual(self.port.state.channels, (expected,))
        self.assertTrue(self.port.off_typed("channelChanged", typed))
        self.assertFalse(self.port.off_typed("channelChanged", typed))
        self.assertTrue(self.port.off("channelChanged", received.append))
        self.assertFalse(self.port.off("channelChanged", received.append))
        await self.notify("channelChanged", {"id": "second"})
        self.assertEqual(self.port.state.channels, (expected, Channel("second")))
        await self.notify("channelsChanged", {"channels": []})
        self.assertEqual(self.port.state.channels, ())
        self.assertEqual(len(received), 3)

    async def test_getters_and_notifications_share_nested_device_state(self) -> None:
        await self.connect()
        self.messaging.call.side_effect = [
            {
                "inputDevices": [
                    {
                        "id": "dev",
                        "inputs": [{"id": "mic", "name": "Mic"}, {"id": "aux"}],
                    }
                ]
            },
            {
                "mainOutput": {"outputDeviceId": "dev", "outputId": "a"},
                "outputDevices": [
                    {"id": "dev", "outputs": [{"id": "a", "name": "A"}, {"id": "b"}]}
                ],
            },
            {"mixes": [{"id": "mix", "name": "Stream", "isMuted": True}]},
            {"appID": "EWL", "interfaceRevision": "2"},
        ]
        await self.port.call("getInputDevices")
        await self.port.call("getOutputDevices")
        await self.port.call("getMixes")
        await self.port.call("getApplicationInfo")
        before = self.port.state
        await self.notify(
            "inputDeviceChanged",
            {"id": "dev", "inputs": [{"id": "mic", "isMuted": True}]},
        )
        await self.notify(
            "outputDeviceChanged", {"id": "dev", "outputs": [{"id": "a", "level": 0}]}
        )
        await self.notify("mixChanged", {"id": "mix", "isMuted": False})
        after = self.port.state
        self.assertEqual(after.application_info, ApplicationInfo("EWL", "2"))
        self.assertEqual(
            after.input_devices,
            (
                InputDevice(
                    "dev",
                    inputs=[Input("mic", name="Mic", is_muted=True), Input("aux")],
                ),
            ),
        )
        self.assertEqual(
            after.output_devices,
            (
                OutputDevice(
                    "dev", outputs=[Output("a", name="A", level=0), Output("b")]
                ),
            ),
        )
        self.assertEqual(after.main_output, MainOutput("dev", "a"))
        self.assertEqual(after.mixes, (Mix("mix", name="Stream", is_muted=False),))
        self.assertTrue(before.mixes[0].is_muted)
        self.assertNotEqual(before.input_devices, after.input_devices)
        self.assertNotEqual(before.output_devices, after.output_devices)
        await self.notify("mixesChanged", {"mixes": [{"id": "other"}]})
        await self.notify("inputDevicesChanged", {"inputDevices": []})
        await self.notify(
            "outputDevicesChanged",
            {
                "mainOutput": {"outputDeviceId": "other", "outputId": ""},
                "outputDevices": [],
            },
        )
        self.assertEqual(
            self.port.state,
            StateSnapshot(
                application_info=ApplicationInfo("EWL", "2"),
                mixes=(Mix("other"),),
                main_output=MainOutput("other", ""),
            ),
        )

    async def test_soundboard_and_window_reads_share_state_with_events(self) -> None:
        await self.connect()
        self.messaging.call.side_effect = [
            {"categories": [{"id": "fx", "name": "Effects"}]},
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
            {"windowMode": "fullSized"},
        ]
        await self.port.call("getSoundCategories")
        sounds = await self.port.call("getSounds")
        await self.port.call("getWindowMode")
        before = self.port.state
        self.assertEqual(before.sound_categories, (SoundCategory("fx", "Effects"),))
        self.assertEqual(before.window_mode, WindowMode("fullSized"))
        sounds[0].friendly_name = "changed by caller"
        received: list[WaveLinkEvent] = []
        self.port.on_typed("soundChanged", received.append)
        await self.notify("soundChanged", {"id": "bell", "isPlaying": True})
        playing = Sound("bell", friendly_name="Bell", category_id="fx", is_playing=True)
        self.assertEqual(received, [playing])
        self.assertEqual(self.port.state.sounds, (playing,))
        await self.notify("soundChanged", {"id": "bell", "progress": 0.6})
        await self.notify("soundChanged", {"id": "bell", "categoryId": None})
        updated = self.port.state.sounds[0]
        self.assertIsNone(updated.category_id)
        self.assertEqual(updated.progress, 0.6)
        self.assertTrue(updated.is_playing)
        self.assertEqual(before.sounds[0].category_id, "fx")
        await self.notify("soundChanged", {"id": "bell", "isPlaying": False})
        self.assertIsNone(self.port.state.sounds[0].progress)
        await self.notify("soundsChanged", {"sounds": []})
        await self.notify("soundCategoriesChanged", {"categories": []})
        await self.notify("windowModeChanged", {"windowMode": "compacted"})
        self.assertEqual(self.port.state.sounds, ())
        self.assertEqual(self.port.state.sound_categories, ())
        self.assertEqual(self.port.state.window_mode, WindowMode("compacted"))

    async def test_remote_patches_only_update_matching_nested_items(self) -> None:
        await self.connect()
        self.messaging.call.return_value = {
            "remoteMixers": [
                {"id": "a", "name": "A", "channels": [], "mixes": []},
                {
                    "id": "b",
                    "name": "B",
                    "channels": [{"id": "remote:b:mic", "name": "Mic"}],
                    "mixes": [{"id": "remote:b:mix", "name": "Stream"}],
                },
            ]
        }
        mixers = await self.port.call("getRemoteMixers")
        mixers[1].channels.clear()
        received: list[WaveLinkEvent] = []
        self.port.on_typed("channelChanged", received.append)
        await self.notify("channelChanged", {"id": "remote:b:mic", "level": 0.6})
        await self.notify("mixChanged", {"id": "remote:b:mix", "isMuted": True})
        await self.notify("mixChanged", {"id": "remote:b:unknown"})
        channel = Channel("remote:b:mic", name="Mic", level=0.6)
        mix = Mix("remote:b:mix", name="Stream", is_muted=True)
        self.assertEqual(received, [channel])
        self.assertEqual(
            self.port.state.remote_mixers,
            (
                RemoteMixer("a", "A", channels=[], mixes=[]),
                RemoteMixer("b", "B", channels=[channel], mixes=[mix]),
            ),
        )
        await self.notify("remoteMixersChanged", {"remoteMixers": []})
        await self.notify("channelChanged", {"id": "remote:b:mic"})
        self.assertEqual(self.port.state.remote_mixers, ())
        self.assertEqual(self.port.state.channels, ())
        self.assertEqual(self.port.state.mixes, ())

    async def test_dynamic_methods_do_not_write_notification_state(self) -> None:
        await self.connect()
        self.messaging.call.return_value = ["unknown"]
        result = await self.port.call(DynamicMethod("channelsChanged"), {"key": 1})
        self.assertEqual(result, ["unknown"])
        self.assertEqual(self.port.state.channels, ())

    async def test_invalid_and_unknown_notifications_are_still_delivered_raw(
        self,
    ) -> None:
        await self.connect()
        raw: list[JsonValue] = []
        typed: list[WaveLinkEvent] = []
        self.port.on("channelChanged", raw.append)
        self.port.on("custom", raw.append)
        self.port.on_typed("channelChanged", typed.append)
        with self.assertRaises(ValueError):
            self.port.on_typed("custom", typed.append)
        with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
            await self.notify("channelChanged", {"id": 5})
        self.assertEqual(self.port.state.channels, ())
        await self.notify("custom", [True, None])
        await self.notify("channelChanged", {"id": "mic"})
        self.assertEqual(raw, [{"id": 5}, [True, None], {"id": "mic"}])
        self.assertEqual(typed, [Channel("mic")])

    async def test_handlers_can_fail_cancel_call_and_stop_the_runtime(self) -> None:
        await self.connect()
        self.messaging.call.return_value = {"mixes": [{"id": "stream"}]}
        stopped = asyncio.Event()
        results: list[object] = []

        def fail(_: object) -> None:
            raise ValueError("boom")

        async def cancel(_: object) -> None:
            raise asyncio.CancelledError

        async def handle(_: object) -> None:
            results.append(await self.port.call("getMixes"))
            await self.runtime.stop()
            stopped.set()

        self.port.on_typed("mixChanged", fail)
        self.port.on("mixChanged", cancel)
        self.port.on("mixChanged", handle)
        self.port.on("mixChanged", results.append)
        with self.assertLogs("wavelink_adapter.runtime", "ERROR") as errors:
            self.notifications.put_nowait(Notification(1, "mixChanged", {"id": "mix"}))
            await asyncio.wait_for(stopped.wait(), timeout=1)
        self.assertEqual(len(errors.records), 2)
        self.assertEqual(results, [[Mix("stream")]])
        self.assertFalse(self.port.is_ready)
        with self.assertRaises(RuntimeStopped):
            self.runtime.start()

    async def test_handler_can_await_stop_in_a_child_task(self) -> None:
        await self.connect()
        stopped = asyncio.Event()

        async def handler(_: object) -> None:
            await asyncio.create_task(self.runtime.stop())
            stopped.set()

        self.port.on("shutdown", handler)
        self.notifications.put_nowait(Notification(1, "shutdown", None))
        await asyncio.wait_for(stopped.wait(), timeout=1)
        self.assertEqual(self.port.session.phase, "stopped")

    async def test_task_outliving_its_handler_waits_for_the_next_handler_to_exit(
        self,
    ) -> None:
        await self.connect()
        started = asyncio.Event()
        release = asyncio.Event()
        finished = asyncio.Event()
        tasks: list[asyncio.Task[None]] = []

        async def stop_later() -> None:
            await started.wait()
            await self.runtime.stop()

        def schedule(_: object) -> None:
            tasks.append(asyncio.create_task(stop_later()))

        async def block(_: object) -> None:
            started.set()
            try:
                await release.wait()
            finally:
                finished.set()

        self.port.on("schedule", schedule)
        self.port.on("block", block)
        await self.notify("schedule", None)
        self.notifications.put_nowait(Notification(1, "block", None))
        try:
            await asyncio.wait_for(tasks[0], timeout=1)
            self.assertTrue(finished.is_set())
        finally:
            release.set()

    async def test_cancelling_current_handler_task_keeps_session_alive(self) -> None:
        await self.connect()
        received: list[object] = []

        async def cancel(_: object) -> None:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)

        self.port.on_typed("channelChanged", cancel)
        self.port.on_typed("channelChanged", received.append)
        self.port.on("channelChanged", received.append)
        with self.assertLogs("wavelink_adapter.runtime", "ERROR"):
            await self.notify("channelChanged", {"id": "one"})
        self.port.off_typed("channelChanged", cancel)
        await self.notify("channelChanged", {"id": "two"})
        self.assertEqual(
            received, [Channel("one"), {"id": "one"}, Channel("two"), {"id": "two"}]
        )
        self.assertTrue(self.port.is_ready)
        self.assertEqual(self.port.state.channels, (Channel("one"), Channel("two")))

    async def test_handlers_and_streams_get_independent_nested_values(self) -> None:
        await self.connect()
        typed: list[WaveLinkEvent] = []
        raw: list[JsonValue] = []

        def mutate(event: WaveLinkEvent) -> None:
            assert isinstance(event, Channel)
            event.level = 0.9
            event.extra.clear()

        def change_raw(params: JsonValue) -> None:
            assert isinstance(params, dict)
            nested = params["nested"]
            assert isinstance(nested, list)
            nested.clear()

        self.port.on_typed("channelChanged", mutate)
        self.port.on_typed("channelChanged", typed.append)
        self.port.on("channelChanged", change_raw)
        self.port.on("channelChanged", raw.append)
        stream = self.port.stream_events("channelChanged")
        async with asyncio.timeout(2), aclosing(stream):
            event = asyncio.ensure_future(anext(stream))
            await asyncio.sleep(0)
            await self.notify(
                "channelChanged", {"id": "mic", "level": 0.1, "nested": [1]}
            )
            expected = Channel("mic", level=0.1, extra={"nested": [1]})
            self.assertEqual(raw, [expected.to_dict()])
            self.assertEqual(typed, [expected])
            mutate(typed[0])
            self.assertEqual(await event, expected)
            self.assertEqual(self.port.state.channels, (expected,))

    async def test_stream_backpressure_cleanup_and_shutdown(self) -> None:
        await self.connect()
        with self.assertRaises(ValueError):
            await anext(self.port.stream_events("custom"))
        with self.assertRaises(ValueError):
            await anext(self.port.stream_events("levelMeterChanged", queue_size=0))
        stream = self.port.stream_events("levelMeterChanged", queue_size=1)
        first = asyncio.ensure_future(anext(stream))
        await asyncio.sleep(0)
        await self.notify("levelMeterChanged", {"channels": [{"id": "a"}]})
        self.assertEqual(await first, LevelMeterChanged(channels=[MeterEntry("a")]))
        await self.notify("levelMeterChanged", {"channels": [{"id": "b"}]})
        with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
            await self.notify("levelMeterChanged", {"channels": [{"id": "c"}]})
        self.assertEqual(
            await anext(stream), LevelMeterChanged(channels=[MeterEntry("b")])
        )
        self.assertEqual(
            self.port.state.level_meters, LevelMeterChanged(channels=[MeterEntry("c")])
        )
        await stream.aclose()
        with self.assertNoLogs("wavelink_adapter.runtime", "WARNING"):
            await self.notify("levelMeterChanged", {})
            await self.notify("levelMeterChanged", {})
        await self.notify("focusedAppChanged", {"id": "app"})
        self.assertEqual(self.port.state.focused_app, FocusedAppChanged("app"))
        self.messaging.call.assert_not_awaited()
        other = self.port.stream_events("mixChanged")
        waiting = asyncio.ensure_future(anext(other))
        await asyncio.sleep(0)
        await self.runtime.stop()
        with self.assertRaises(StopAsyncIteration):
            await waiting

    async def test_stream_survives_reconnect_without_buffered_old_events(self) -> None:
        await self.connect()
        stream = self.port.stream_events("channelChanged", queue_size=1)
        async with asyncio.timeout(2), aclosing(stream):
            first = asyncio.ensure_future(anext(stream))
            await asyncio.sleep(0)
            await self.notify("channelChanged", {"id": "first"})
            self.assertEqual(await first, Channel("first"))
            await self.notify("channelChanged", {"id": "buffered"})
            self.sessions.put_nowait(Disconnected(1, "lost", 0))
            self.sessions.put_nowait(connected(2))
            while self.port.connection_id != 2:
                await asyncio.sleep(0)
            await self.port.wait_until_ready()
            await self.notify("channelChanged", {"id": "new"}, connection_id=2)
            self.assertEqual(await anext(stream), Channel("new"))

    async def test_handler_can_stop_during_disconnect_cleanup(self) -> None:
        await self.connect()
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def handler(_: object) -> None:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await self.runtime.stop()
                stopped.set()

        self.port.on("custom", handler)
        async with asyncio.timeout(2):
            self.notifications.put_nowait(Notification(1, "custom", None))
            await started.wait()
            self.sessions.put_nowait(Disconnected(1, "lost", 0))
            await stopped.wait()
            self.assertFalse(self.port.is_ready)

    async def test_stop_interrupts_pending_calls_and_ready_waiters(self) -> None:
        await self.connect()
        started = asyncio.Event()

        async def blocked(*args: object, **kwargs: object) -> None:
            started.set()
            await asyncio.Event().wait()

        self.messaging.call.side_effect = blocked
        async with asyncio.timeout(2):
            pending = asyncio.create_task(self.port.call("getChannels"))
            await started.wait()
            self.sessions.put_nowait(Disconnected(1, "gone", 0))
            while self.port.is_ready:
                await asyncio.sleep(0)
            waiter = asyncio.create_task(self.port.wait_until_ready())
            await asyncio.sleep(0)
            await self.runtime.stop()
            for task in (pending, waiter):
                with self.assertRaises(RuntimeStopped):
                    await task
            with self.assertRaises(RuntimeStopped):
                await self.port.call("getChannels")
            self.assertEqual(self.port.state, StateSnapshot())

    async def test_probe_revision_controls_wire_format_across_metadata_reads(
        self,
    ) -> None:
        self.runtime.start()
        probe: JsonValue = {"appID": "EWL", "interfaceRevision": "03"}
        self.sessions.put_nowait(Connected(1, "local", probe))
        await self.port.wait_until_ready(timeout=1)
        main = MainOutput("dev", "phones")
        expected = {"mainOutput": main.to_dict()}
        for refresh in (False, True):
            if refresh:
                self.messaging.call.return_value = {
                    "appID": "EWL",
                    "interfaceRevision": 2,
                }
                await self.port.call("getApplicationInfo")
                self.assertEqual(
                    self.port.state.application_info, ApplicationInfo("EWL", 2)
                )
            self.messaging.call.return_value = expected
            await self.port.call("setOutputDevice", main)
            self.messaging.call.assert_awaited_with(
                "setOutputDevice", expected, timeout=None, expected_connection_id=1
            )

    async def test_revision_three_uses_current_request_shapes(self) -> None:
        self.runtime.start()
        self.sessions.put_nowait(
            Connected(1, "local", {"appID": "EWL", "interfaceRevision": 3})
        )
        await self.port.wait_until_ready(timeout=1)
        main = MainOutput("dev", "phones")
        output = OutputDeviceUpdate("dev", [OutputUpdate("phones", level=0.4)])
        old_mix = ChannelMixUpdate(mix_id="remote:pc:mix", level=0.5)
        channel = ChannelUpdate("remote:pc:mic", mixes=[old_mix])
        for method, params, expected in (
            ("setOutputDevice", main, SetOutputDeviceParams(main_output=main)),
            ("setOutputDevice", output, SetOutputDeviceParams(output_device=output)),
            (
                "setChannel",
                channel,
                ChannelUpdate(
                    "remote:pc:mic",
                    mixes=[ChannelMixUpdate(id="remote:pc:mix", level=0.5)],
                ),
            ),
        ):
            self.messaging.call.return_value = expected.to_dict()
            self.assertEqual(
                await self.port.call(DynamicMethod(method), params), expected
            )
            self.messaging.call.assert_awaited_with(
                method, expected.to_dict(), timeout=None, expected_connection_id=1
            )
        self.assertIsNone(old_mix.id)
        self.assertEqual(old_mix.mix_id, "remote:pc:mix")
        self.messaging.call.reset_mock()
        for method, invalid, key in (
            (
                "setChannel",
                ChannelUpdate("mic", effects=[EffectUpdate("fx")]),
                "isEnabled",
            ),
            (
                "setInputDevice",
                InputDeviceUpdate(
                    "dev", [InputUpdate("mic", dsp_effects=[EffectUpdate("fx")])]
                ),
                "isEnabled",
            ),
            ("setOutputDevice", OutputDeviceUpdate("dev"), "outputs"),
        ):
            with (
                self.subTest(method=method),
                self.assertRaisesRegex(ContractError, f"{method} params.*{key}"),
            ):
                await self.port.call(DynamicMethod(method), invalid)
        self.messaging.call.assert_not_awaited()

    async def test_revision_three_channel_meter_is_independent_of_per_mix_meters(
        self,
    ) -> None:
        self.runtime.start()
        probe: JsonValue = {"appID": "EWL", "interfaceRevision": "3"}
        self.sessions.put_nowait(Connected(1, "local", probe))
        await self.port.wait_until_ready(timeout=1)
        per_mix = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription(
                "channel", "remote:pc:mic", True, "remote:pc:mix"
            )
        )
        master = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription(
                "channel", "remote:pc:mic", False
            )
        )
        for update in (per_mix, master):
            self.messaging.call.return_value = update.to_dict()
            await self.port.call("setSubscription", update)
        self.messaging.call.reset_mock()
        self.messaging.call.return_value = per_mix.to_dict()
        self.sessions.put_nowait(Disconnected(1, "gone", 0))
        self.sessions.put_nowait(Connected(2, "local", probe))
        async with asyncio.timeout(1):
            while self.port.connection_id != 2:
                await asyncio.sleep(0)
            await self.port.wait_until_ready()
        self.messaging.call.assert_awaited_once_with(
            "setSubscription", per_mix.to_dict(), timeout=None, expected_connection_id=2
        )

    async def test_disabled_meter_stays_disabled_after_revision_change(self) -> None:
        await self.connect(revision=2)
        self.messaging.call.side_effect = lambda method, params, **kwargs: params
        enable = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription("mix", "main", True, "stream")
        )
        disable = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription("mix", "main", False, "stream")
        )
        for connection_id, revision in ((2, 3), (4, 2)):
            with self.subTest(revision=revision):
                await self.port.call("setSubscription", enable)
                self.messaging.call.reset_mock()
                await self.connect(connection_id, revision)
                self.messaging.call.assert_awaited_once_with(
                    "setSubscription",
                    enable.to_dict(),
                    timeout=None,
                    expected_connection_id=connection_id,
                )
                await self.port.call("setSubscription", disable)
                self.messaging.call.reset_mock()
                await self.connect(connection_id + 1, revision)
                self.messaging.call.assert_not_awaited()

    async def test_revision_change_merges_equivalent_meters_in_registration_order(
        self,
    ) -> None:
        await self.connect(revision=2)
        self.messaging.call.side_effect = lambda method, params, **kwargs: params
        blank = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription("channel", "mic", True, "")
        )
        master = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription("channel", "mic", True)
        )
        for update in (blank, meter("a"), master):
            await self.port.call("setSubscription", update)
        self.messaging.call.reset_mock()
        await self.connect(2, 3)
        self.assertEqual(
            [request.args[1] for request in self.messaging.call.await_args_list],
            [master.to_dict(), meter("a").to_dict()],
        )

    async def test_late_meter_cleanup_cannot_remove_new_session_registration(
        self,
    ) -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def late_reply(
            method: str, params: JsonValue, **kwargs: object
        ) -> JsonValue:
            started.set()
            await release.wait()
            return params

        await self.connect(revision=2)
        self.messaging.call.side_effect = late_reply
        async with asyncio.timeout(2):
            stale = asyncio.create_task(
                self.port.call("setSubscription", meter("a", False))
            )
            await started.wait()
            self.messaging.call.side_effect = lambda method, params, **kwargs: params
            await self.connect(2, 3)
            self.assertEqual(self.port.session.restoration, ())
            await self.port.call("setSubscription", meter("a"))
            release.set()
            await stale
            self.messaging.call.reset_mock()
            await self.connect(3, 3)
            self.messaging.call.assert_awaited_once_with(
                "setSubscription",
                meter("a").to_dict(),
                timeout=None,
                expected_connection_id=3,
            )

    async def test_invalid_meter_key_reaches_protocol_validation(self) -> None:
        await self.connect()
        update = meter("a")
        cast(Any, update.level_meter_changed).id = []
        with self.assertRaisesRegex(ContractError, "levelMeterChanged.id"):
            await self.port.call("setSubscription", update)
        self.messaging.call.assert_not_awaited()

    async def test_restore_only_confirmed_subscriptions_and_plugin_snapshot(
        self,
    ) -> None:
        await self.connect()
        plugin = SetPluginInfoParams(["SD"])
        self.messaging.call.return_value = {}
        await self.port.call("setPluginInfo", plugin)
        plugin.connected_devices.clear()

        other = SubscriptionUpdate(
            level_meter_changed=LevelMeterSubscription("output", "dev", True, "a")
        )
        combined = SubscriptionUpdate(
            focused_app_changed=FocusedAppSubscription(True),
            level_meter_changed=LevelMeterSubscription("input", "dev", True, "a"),
        )
        for params in (combined, meter("b"), meter("a", False), other, meter("b")):
            self.messaging.call.return_value = params.to_dict()
            await self.port.call("setSubscription", params)
        self.messaging.call.return_value = focused(False).to_dict()
        with self.assertRaises(ContractError):
            await self.port.call("setSubscription", meter("bad"))
        self.port.on_typed("focusedAppChanged", print)
        self.port.off_typed("focusedAppChanged", print)
        self.messaging.call.reset_mock()
        self.messaging.call.side_effect = [
            {},
            TimeoutError(),
            meter("b").to_dict(),
            other.to_dict(),
            meter(None, False).to_dict(),
            focused(False).to_dict(),
            {},
            other.to_dict(),
        ]
        async with asyncio.timeout(2):
            with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
                self.sessions.put_nowait(Disconnected(1, "gone", 0))
                self.sessions.put_nowait(connected(2))
                while self.port.connection_id != 2:
                    await asyncio.sleep(0)
                self.assertEqual(await self.port.wait_until_ready(), 2)
            self.assertEqual(
                self.messaging.call.await_args_list,
                [
                    call(
                        "setPluginInfo",
                        {"connectedDevices": ["SD"]},
                        timeout=None,
                        expected_connection_id=2,
                    ),
                    call(
                        "setSubscription",
                        focused().to_dict(),
                        timeout=None,
                        expected_connection_id=2,
                    ),
                    call(
                        "setSubscription",
                        meter("b").to_dict(),
                        timeout=None,
                        expected_connection_id=2,
                    ),
                    call(
                        "setSubscription",
                        other.to_dict(),
                        timeout=None,
                        expected_connection_id=2,
                    ),
                ],
            )
            await self.port.call("setSubscription", meter(None, False))
            await self.port.call("setSubscription", focused(False))
            self.messaging.call.reset_mock()
            self.sessions.put_nowait(Disconnected(2, "gone", 0))
            self.sessions.put_nowait(connected(3))
            while self.port.connection_id != 3:
                await asyncio.sleep(0)
            self.assertEqual(await self.port.wait_until_ready(), 3)
            self.assertEqual(
                self.messaging.call.await_args_list,
                [
                    call(
                        "setPluginInfo",
                        {"connectedDevices": ["SD"]},
                        timeout=None,
                        expected_connection_id=3,
                    ),
                    call(
                        "setSubscription",
                        other.to_dict(),
                        timeout=None,
                        expected_connection_id=3,
                    ),
                ],
            )


class RuntimeSessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.protocol = AsyncMock(spec_set=ProtocolPort)
        self.sessions: asyncio.Queue[SessionEvent] = asyncio.Queue()
        self.notifications: asyncio.Queue[ProtocolNotification] = asyncio.Queue()
        self.protocol.next_session_event.side_effect = self.sessions.get
        self.protocol.next_notification.side_effect = self.notifications.get
        self.runtime = Runtime(self.protocol)
        self.port = self.runtime.port
        self.addAsyncCleanup(self.runtime.stop)
        self.runtime.start()
        self.sessions.put_nowait(connected(1))
        await self.port.wait_until_ready(timeout=1)

    async def test_future_notification_waits_and_late_rpc_cannot_change_new_state(
        self,
    ) -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def late_read(*args: object, **kwargs: object) -> list[Channel]:
            started.set()
            await release.wait()
            return [Channel("old")]

        self.protocol.call.side_effect = late_read
        seen: list[object] = []
        self.port.on_typed("channelChanged", seen.append)
        message = ProtocolNotification(
            2, "channelChanged", {"id": "new"}, Channel("new")
        )
        async with asyncio.timeout(2):
            read = asyncio.create_task(self.port.call("getChannels"))
            await started.wait()
            self.notifications.put_nowait(message)
            while not self.notifications.empty():
                await asyncio.sleep(0)
            self.assertEqual(seen, [])
            self.sessions.put_nowait(Disconnected(1, "gone", 0))
            self.sessions.put_nowait(connected(2))
            while not seen:
                await asyncio.sleep(0)
            self.assertEqual(seen, [Channel("new")])
            release.set()
            self.assertEqual(await read, [Channel("old")])
            self.assertEqual(self.port.state.channels, (Channel("new"),))

    async def test_restore_connection_error_aborts_remaining_steps(self) -> None:
        self.protocol.call.side_effect = [
            focused(),
            meter("a"),
            ConnectionError("stale"),
            focused(),
            meter("a"),
        ]
        await self.port.call("setSubscription", focused())
        await self.port.call("setSubscription", meter("a"))
        self.protocol.call.reset_mock()
        async with asyncio.timeout(2):
            self.sessions.put_nowait(Disconnected(1, "lost", 0))
            self.sessions.put_nowait(connected(2))
            while not self.protocol.call.await_count:
                await asyncio.sleep(0)
            self.assertFalse(self.port.is_ready)
            self.protocol.call.assert_awaited_once_with(
                "setSubscription", focused(), expected_connection_id=2
            )
            self.sessions.put_nowait(Disconnected(2, "gone", 0))
            self.sessions.put_nowait(connected(3))
            self.assertEqual(await self.port.wait_until_ready(), 3)
            self.assertEqual(
                self.protocol.call.await_args_list[1:],
                [
                    call("setSubscription", focused(), expected_connection_id=3),
                    call("setSubscription", meter("a"), expected_connection_id=3),
                ],
            )

    async def test_terminal_session_read_stops_the_runtime(self) -> None:
        self.protocol.next_session_event.side_effect = MessagingStopped
        self.sessions.put_nowait(Disconnected(1, "lost", 0))
        async with asyncio.timeout(1):
            while self.port.is_ready:
                await asyncio.sleep(0)
            with self.assertRaises(RuntimeStopped):
                await self.port.wait_until_ready()

    async def test_cancellation_and_timeout_are_not_retried_or_remembered(self) -> None:
        started = asyncio.Event()

        async def blocked(*args: object, **kwargs: object) -> None:
            started.set()
            await asyncio.Event().wait()

        self.protocol.call.side_effect = blocked
        async with asyncio.timeout(2):
            pending = asyncio.create_task(self.port.call("setSubscription", meter("a")))
            await started.wait()
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending
            self.protocol.call.side_effect = TimeoutError("deadline")
            with self.assertRaisesRegex(TimeoutError, "deadline"):
                await self.port.call("setPluginInfo", SetPluginInfoParams(["SD"]))
            self.sessions.put_nowait(Disconnected(1, "lost", 0))
            self.sessions.put_nowait(connected(2))
            while self.port.connection_id != 2:
                await asyncio.sleep(0)
            self.assertEqual(await self.port.wait_until_ready(), 2)
            self.assertEqual(self.protocol.call.await_count, 2)


class RuntimeMessagingTests(unittest.IsolatedAsyncioTestCase):
    """Run the real request and event paths up to the four transport ports."""

    async def asyncSetUp(self) -> None:
        self.outgoing: asyncio.Queue[Request] = asyncio.Queue()
        self.incoming: asyncio.Queue[Incoming] = asyncio.Queue()
        self.sessions: asyncio.Queue[SessionEvent] = asyncio.Queue()
        self.notifications: asyncio.Queue[Notification] = asyncio.Queue(maxsize=1)
        self.messaging = Messaging(
            TransportPorts(
                self.outgoing, self.incoming, self.notifications, self.sessions
            ),
            rpc_timeout=None,
        )
        self.runtime = Runtime(Protocol(self.messaging.port).port)
        self.port = self.runtime.port
        self.addAsyncCleanup(self.messaging.stop)
        self.addAsyncCleanup(self.runtime.stop)
        self.messaging.start()
        self.runtime.start()
        self.sessions.put_nowait(connected(1))
        await self.port.wait_until_ready(timeout=1)

    async def subscribe(self, params: SubscriptionUpdate) -> None:
        pending = asyncio.create_task(self.port.call("setSubscription", params))
        request = await self.outgoing.get()
        self.incoming.put_nowait(Response(1, request.request_id, request.params))
        self.assertEqual(await pending, params)

    async def test_buffered_event_cannot_roll_back_a_newer_read(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        received = asyncio.Event()

        async def slow(_: object) -> None:
            started.set()
            await release.wait()

        self.port.on("custom", slow)
        self.port.on("channelChanged", lambda _: received.set())
        async with asyncio.timeout(2):
            await self.notifications.put(Notification(1, "custom", {}))
            await started.wait()
            info = ResponseInfo()
            read = asyncio.create_task(
                self.port.call("getChannels", response_info=info)
            )
            request = await self.outgoing.get()
            await self.notifications.put(
                Notification(1, "channelChanged", {"id": "mic", "level": 0.1})
            )
            reply = Response(
                1, request.request_id, {"channels": [{"id": "mic", "level": 0.8}]}
            )
            self.incoming.put_nowait(reply)
            self.assertEqual(await read, [Channel("mic", level=0.8)])
            self.assertEqual(info.received_at_ns, reply.received_at_ns)
            release.set()
            await received.wait()
            self.assertEqual(self.port.state.channels, (Channel("mic", level=0.8),))
            received.clear()
            await self.notifications.put(
                Notification(1, "channelChanged", {"id": "mic", "level": 0.4})
            )
            await received.wait()
            self.assertEqual(self.port.state.channels, (Channel("mic", level=0.4),))

    async def test_older_read_finishing_last_only_returns_to_its_caller(self) -> None:
        async with asyncio.timeout(2):
            older = asyncio.create_task(self.port.call("getMixes"))
            first = await self.outgoing.get()
            newer = asyncio.create_task(self.port.call("getMixes"))
            second = await self.outgoing.get()
            self.incoming.put_nowait(
                Response(1, second.request_id, {"mixes": [{"id": "new"}]})
            )
            self.assertEqual(await newer, [Mix("new")])
            self.incoming.put_nowait(
                Response(1, first.request_id, {"mixes": [{"id": "old"}]})
            )
            self.assertEqual(await older, [Mix("old")])
            self.assertEqual(self.port.state.mixes, (Mix("new"),))

    async def test_newer_patch_processed_first_keeps_rest_of_full_snapshot(
        self,
    ) -> None:
        processed = asyncio.Event()
        self.port.on("channelChanged", lambda _: processed.set())
        async with asyncio.timeout(2):
            read = asyncio.create_task(self.port.call("getChannels"))
            request = await self.outgoing.get()
            # The response was decoded first, but its queue is serviced last.
            response = Response(
                1,
                request.request_id,
                {
                    "channels": [
                        {"id": "game"},
                        {"id": "mic", "name": "Mic", "level": 0.1},
                    ]
                },
            )
            await self.notifications.put(
                Notification(1, "channelChanged", {"id": "mic", "level": 0.8})
            )
            await processed.wait()
            self.incoming.put_nowait(response)
            self.assertEqual((await read)[1].level, 0.1)
            self.assertEqual(
                self.port.state.channels,
                (Channel("game"), Channel("mic", name="Mic", level=0.8)),
            )

    async def test_pending_reads_replay_remote_and_local_patches_separately(
        self,
    ) -> None:
        processed = asyncio.Event()
        self.port.on("channelChanged", lambda _: processed.set())
        async with asyncio.timeout(2):
            read = asyncio.create_task(self.port.call("getRemoteMixers"))
            request = await self.outgoing.get()
            local = asyncio.create_task(self.port.call("getChannels"))
            local_request = await self.outgoing.get()
            local_reply = Response(1, local_request.request_id, {"channels": []})
            mixer = RemoteMixer("a", "A", channels=[Channel("remote:a:mic")], mixes=[])
            response = Response(
                1, request.request_id, {"remoteMixers": [mixer.to_dict()]}
            )
            await self.notifications.put(
                Notification(1, "channelChanged", {"id": "remote:a:mic", "level": 0.8})
            )
            await processed.wait()
            processed.clear()
            await self.notifications.put(
                Notification(1, "channelChanged", {"id": "mic", "level": 0.3})
            )
            await processed.wait()
            self.incoming.put_nowait(local_reply)
            self.incoming.put_nowait(response)
            self.assertEqual(await local, [])
            self.assertEqual(await read, [mixer])
            self.assertEqual(self.port.state.remote_mixers[0].channels[0].level, 0.8)
            self.assertEqual(self.port.state.channels, (Channel("mic", level=0.3),))

    async def test_reverse_confirmations_restore_last_success_per_setting(self) -> None:
        async with asyncio.timeout(2):
            enable = asyncio.create_task(self.port.call("setSubscription", focused()))
            first = await self.outgoing.get()
            disable = asyncio.create_task(
                self.port.call("setSubscription", focused(False))
            )
            second = await self.outgoing.get()
            plugin1 = asyncio.create_task(
                self.port.call("setPluginInfo", SetPluginInfoParams(["old"]))
            )
            third = await self.outgoing.get()
            plugin2 = asyncio.create_task(
                self.port.call("setPluginInfo", SetPluginInfoParams(["new"]))
            )
            fourth = await self.outgoing.get()
            for request in (fourth, third, second, first):
                result = {} if request.method == "setPluginInfo" else request.params
                self.incoming.put_nowait(Response(1, request.request_id, result))
            await asyncio.gather(enable, disable, plugin1, plugin2)
            self.sessions.put_nowait(Disconnected(1, "lost", 4))
            self.sessions.put_nowait(connected(2))
            restored = await self.outgoing.get()
            self.assertEqual(
                restored, Request(2, 1, "setPluginInfo", {"connectedDevices": ["new"]})
            )
            self.incoming.put_nowait(Response(2, 1, {}))
            self.assertEqual(await self.port.wait_until_ready(), 2)
            self.assertTrue(self.outgoing.empty())

    async def test_meter_history_is_released_while_other_updates_are_pending(
        self,
    ) -> None:
        async with asyncio.timeout(2):
            pending = asyncio.create_task(
                self.port.call("setSubscription", meter("old"))
            )
            request = await self.outgoing.get()
            await self.subscribe(meter("old", False))
            for index in range(10):
                await self.subscribe(meter(str(index)))
                await self.subscribe(meter(str(index), False))
            # Only the pending enable still needs a record of its later removal.
            retained = len(self.runtime._subscriptions._confirmed)
            self.incoming.put_nowait(Response(1, request.request_id, request.params))
            await pending
            self.assertEqual(retained, 1)
            self.assertFalse(self.runtime._subscriptions._confirmed)
            self.assertEqual(list(self.runtime._subscriptions.restoration()), [])

    async def test_reverse_meter_replies_restore_in_registration_order(self) -> None:
        async with asyncio.timeout(2):
            first = asyncio.create_task(self.port.call("setSubscription", meter("a")))
            request = await self.outgoing.get()
            await self.subscribe(meter("b"))
            await self.subscribe(meter("a"))
            self.incoming.put_nowait(Response(1, request.request_id, request.params))
            await first
            self.sessions.put_nowait(Disconnected(1, "lost", 3))
            self.sessions.put_nowait(connected(2))
            for sub_id in ("a", "b"):
                restored = await self.outgoing.get()
                self.assertEqual(restored.params, meter(sub_id).to_dict())
                self.incoming.put_nowait(
                    Response(2, restored.request_id, restored.params)
                )
            self.assertEqual(await self.port.wait_until_ready(), 2)

    async def test_target_removal_only_supersedes_earlier_meter_requests(self) -> None:
        async with asyncio.timeout(2):
            old = asyncio.create_task(self.port.call("setSubscription", meter("old")))
            first = await self.outgoing.get()
            remove = asyncio.create_task(
                self.port.call("setSubscription", meter(None, False))
            )
            second = await self.outgoing.get()
            new = asyncio.create_task(self.port.call("setSubscription", meter("new")))
            third = await self.outgoing.get()
            for request in (third, second, first):
                self.incoming.put_nowait(
                    Response(1, request.request_id, request.params)
                )
            await asyncio.gather(old, remove, new)
            self.sessions.put_nowait(Disconnected(1, "lost", 3))
            self.sessions.put_nowait(connected(2))
            restored = await self.outgoing.get()
            self.assertEqual(
                restored, Request(2, 1, "setSubscription", meter("new").to_dict())
            )
            self.incoming.put_nowait(Response(2, 1, restored.params))
            self.assertEqual(await self.port.wait_until_ready(), 2)
            self.assertTrue(self.outgoing.empty())

    async def test_late_removal_preserves_order_of_new_registrations(self) -> None:
        async with asyncio.timeout(2):
            await self.subscribe(meter("a"))
            removal = asyncio.create_task(
                self.port.call("setSubscription", meter("a", False))
            )
            request = await self.outgoing.get()
            for sub_id in ("b", "a", "c", "a"):
                await self.subscribe(meter(sub_id))
            self.incoming.put_nowait(Response(1, request.request_id, request.params))
            await removal
            self.assertEqual(
                list(self.runtime._subscriptions.restoration()),
                [("setSubscription", meter(sub_id)) for sub_id in ("b", "a", "c")],
            )

    async def test_failed_disable_does_not_supersede_a_pending_enable(self) -> None:
        async with asyncio.timeout(2):
            enable = asyncio.create_task(self.port.call("setSubscription", meter("a")))
            first = await self.outgoing.get()
            disable = asyncio.create_task(
                self.port.call("setSubscription", meter("a", False))
            )
            second = await self.outgoing.get()
            self.incoming.put_nowait(
                Response(1, second.request_id, error={"code": -1, "message": "refused"})
            )
            with self.assertRaises(RpcError):
                await disable
            self.incoming.put_nowait(Response(1, first.request_id, first.params))
            await enable
            self.sessions.put_nowait(Disconnected(1, "lost", 2))
            self.sessions.put_nowait(connected(2))
            restored = await self.outgoing.get()
            self.assertEqual(
                restored, Request(2, 1, "setSubscription", meter("a").to_dict())
            )
            self.incoming.put_nowait(Response(2, 1, restored.params))
            self.assertEqual(await self.port.wait_until_ready(), 2)

    async def test_confirmation_immediately_before_disconnect_is_restored(self) -> None:
        async with asyncio.timeout(2):
            pending = asyncio.create_task(self.port.call("setSubscription", focused()))
            request = await self.outgoing.get()
            self.incoming.put_nowait(Response(1, request.request_id, request.params))
            self.sessions.put_nowait(Disconnected(1, "lost", 1))
            self.sessions.put_nowait(connected(2))
            self.assertEqual(await pending, focused())
            while self.port.connection_id != 2 or (
                not self.port.is_ready and self.outgoing.empty()
            ):
                await asyncio.sleep(0)
            self.assertFalse(self.port.is_ready)
            restored = self.outgoing.get_nowait()
            self.assertEqual(
                restored, Request(2, 1, "setSubscription", focused().to_dict())
            )
            self.incoming.put_nowait(Response(2, 1, restored.params))
            self.assertEqual(await self.port.wait_until_ready(), 2)

    async def test_loss_during_restore_defers_events_and_restarts_on_new_id(
        self,
    ) -> None:
        received: list[object] = []
        self.port.on_typed("channelChanged", received.append)
        self.port.on("channelChanged", received.append)
        async with asyncio.timeout(2):
            await self.subscribe(focused())
            await self.subscribe(meter("mic"))
            self.sessions.put_nowait(Disconnected(1, "lost", 2))
            self.sessions.put_nowait(connected(2))
            first = await self.outgoing.get()
            self.assertEqual(
                first, Request(2, 1, "setSubscription", focused().to_dict())
            )
            self.assertFalse(self.port.is_ready)
            waiter = asyncio.create_task(self.port.wait_until_ready())
            self.notifications.put_nowait(
                Notification(2, "channelChanged", {"id": "stale"})
            )
            while not self.notifications.empty():
                await asyncio.sleep(0)
            self.assertEqual(received, [])
            with self.assertRaises(ConnectionError):
                await self.port.call("getChannels")
            self.assertTrue(self.outgoing.empty())
            self.sessions.put_nowait(Disconnected(2, "lost again", 0))
            self.sessions.put_nowait(ConnectionFailed("offline"))
            self.sessions.put_nowait(connected(3))
            retry = await self.outgoing.get()
            self.assertEqual(
                retry, Request(3, 1, "setSubscription", focused().to_dict())
            )
            self.assertFalse(waiter.done())
            self.incoming.put_nowait(Response(3, 1, retry.params))
            second = await self.outgoing.get()
            self.assertEqual(
                second, Request(3, 2, "setSubscription", meter("mic").to_dict())
            )
            self.notifications.put_nowait(
                Notification(3, "channelChanged", {"id": "mic"})
            )
            self.assertFalse(self.port.is_ready)
            self.assertEqual(self.port.state.channels, ())
            self.incoming.put_nowait(Response(3, 2, second.params))
            self.assertEqual(await waiter, 3)
            while len(received) < 2:
                await asyncio.sleep(0)
            self.assertEqual(received, [Channel("mic"), {"id": "mic"}])
            self.assertEqual(self.port.state.channels, (Channel("mic"),))

    async def test_blocked_handler_does_not_block_replies_or_reconnection(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        delivered: list[object] = []

        async def blocked(_: object) -> None:
            started.set()
            await release.wait()

        self.port.on_typed("channelChanged", blocked)
        self.port.on("channelChanged", delivered.append)
        async with asyncio.timeout(2):
            self.notifications.put_nowait(
                Notification(1, "channelChanged", {"id": "old"})
            )
            await started.wait()
            self.notifications.put_nowait(
                Notification(1, "channelChanged", {"id": "queued"})
            )
            read = asyncio.create_task(self.port.call("getChannels"))
            first = await self.outgoing.get()
            update = asyncio.create_task(
                self.port.call("setChannel", ChannelUpdate("mic", level=0.1))
            )
            await self.outgoing.get()
            self.incoming.put_nowait(
                Response(1, first.request_id, {"channels": [{"id": "mic"}]})
            )
            self.sessions.put_nowait(Disconnected(1, "lost", 1))
            self.sessions.put_nowait(connected(2))
            self.assertEqual(await read, [Channel("mic")])
            with self.assertRaises(ConnectionError):
                await update
            while self.port.connection_id != 2:
                await asyncio.sleep(0)
            self.assertEqual(await self.port.wait_until_ready(), 2)
            self.assertTrue(self.outgoing.empty())
            release.set()
            await self.notifications.put(
                Notification(2, "channelChanged", {"id": "new"})
            )
            while {"id": "new"} not in delivered:
                await asyncio.sleep(0)
            self.assertEqual(delivered, [{"id": "new"}])
            self.assertEqual(self.port.state.channels, (Channel("new"),))

    async def test_failed_rpc_is_not_remembered_or_replayed(self) -> None:
        async with asyncio.timeout(2):
            pending = asyncio.create_task(self.port.call("setSubscription", focused()))
            request = await self.outgoing.get()
            self.incoming.put_nowait(
                Response(
                    1, request.request_id, error={"code": -1, "message": "refused"}
                )
            )
            with self.assertRaises(RpcError):
                await pending
            self.sessions.put_nowait(Disconnected(1, "lost", 1))
            self.sessions.put_nowait(connected(2))
            while self.port.connection_id != 2:
                await asyncio.sleep(0)
            self.assertEqual(await self.port.wait_until_ready(), 2)
            self.assertTrue(self.outgoing.empty())

    async def test_stopping_runtime_leaves_messaging_available(self) -> None:
        async with asyncio.timeout(2):
            await self.runtime.stop()
            pending = asyncio.create_task(self.messaging.port.call("other"))
            request = await self.outgoing.get()
            self.incoming.put_nowait(Response(1, request.request_id, "OK"))
            self.assertEqual(await pending, "OK")
