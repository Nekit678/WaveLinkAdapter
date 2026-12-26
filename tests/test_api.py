from __future__ import annotations

import asyncio
import inspect
import re
import unittest
from contextlib import aclosing
from typing import Any, assert_type, get_args, get_overloads, get_type_hints
from unittest.mock import AsyncMock

import wavelink_adapter
from wavelink_adapter.api import (
    ApplicationInfo,
    Channel,
    ChannelUpdate,
    JsonValue,
    LevelMeterChanged,
    StateSnapshot,
    WaveLinkAPI,
    WaveLinkDisconnectedError,
    WaveLinkProtocolError,
    WaveLinkRpcError,
    WaveLinkSchemaError,
    WaveLinkSendError,
    WaveLinkTimeoutError,
)
from wavelink_adapter.messaging import Messaging
from wavelink_adapter.protocol import METHOD_REGISTRY, NOTIFICATION_REGISTRY, Protocol
from wavelink_adapter.runtime import Runtime, RuntimePort
from wavelink_adapter.transport import (
    Connected,
    Disconnected,
    Incoming,
    InvalidResponse,
    Notification,
    Request,
    Response,
    SendFailed,
    SessionEvent,
    TransportPorts,
)


class APIBoundaryTests(unittest.IsolatedAsyncioTestCase):
    def test_package_reexports_the_application_api(self) -> None:
        api = wavelink_adapter.api
        self.assertCountEqual(
            wavelink_adapter.__all__, [*api.__all__, "WaveLinkAdapter"]
        )
        for name in api.__all__:
            with self.subTest(name=name):
                self.assertIs(getattr(wavelink_adapter, name), getattr(api, name))

    def test_public_signatures_cover_registered_methods_and_events(self) -> None:
        for method in METHOD_REGISTRY:
            name = re.sub(r"([A-Z])", r"_\1", method).lower()
            operation = getattr(WaveLinkAPI, name)
            self.assertTrue(inspect.iscoroutinefunction(operation), name)
            self.assertIsNotNone(inspect.getdoc(operation), name)

        events: list[str] = []
        for signature in get_overloads(WaveLinkAPI.on_typed):
            events.extend(get_args(get_type_hints(signature)["method"]))
        self.assertCountEqual(events, NOTIFICATION_REGISTRY)

    def test_public_method_annotations_resolve_at_runtime(self) -> None:
        for name, operation in inspect.getmembers(WaveLinkAPI, inspect.isfunction):
            if not name.startswith("_"):
                with self.subTest(method=name):
                    self.assertIn("return", get_type_hints(operation))

    async def test_only_a_runtime_port_is_required(self) -> None:
        port = AsyncMock(spec_set=RuntimePort)
        api = WaveLinkAPI(port)
        port.call.return_value = ChannelUpdate("mic", is_muted=False)
        result = await api.set_channel_mute("mic", True)
        assert_type(result, ChannelUpdate)
        self.assertFalse(result.is_muted)
        port.call.assert_awaited_once_with(
            "setChannel", ChannelUpdate("mic", is_muted=True)
        )

    async def test_missing_changes_cannot_turn_into_empty_updates(self) -> None:
        port = AsyncMock(spec_set=RuntimePort)
        api = WaveLinkAPI(port)
        missing: Any = None
        with self.assertRaises(TypeError):
            await api.set_channel_mute("mic", missing)
        with self.assertRaises(TypeError):
            await api.set_output_mix("dev", "out", missing)
        invalid: Any = "false"
        with self.assertRaises(TypeError):
            await api.set_input_effect_enabled("dev", "in", "fx", True, dsp=invalid)
        textual_level: Any = "0.5"
        with self.assertRaises(TypeError):
            await api.set_channel_level("mic", textual_level)
        port.call.assert_not_awaited()


class APISessionTests(unittest.IsolatedAsyncioTestCase):
    """Run the public API down to the four transport ports without a socket."""

    async def asyncSetUp(self) -> None:
        self.outgoing: asyncio.Queue[Request] = asyncio.Queue()
        self.incoming: asyncio.Queue[Incoming] = asyncio.Queue()
        self.notifications: asyncio.Queue[Notification] = asyncio.Queue()
        self.sessions: asyncio.Queue[SessionEvent] = asyncio.Queue()
        messaging = Messaging(
            TransportPorts(
                self.outgoing, self.incoming, self.notifications, self.sessions
            ),
            rpc_timeout=1,
        )
        self.runtime = Runtime(Protocol(messaging.port).port)
        self.api = WaveLinkAPI(self.runtime.port)
        self.addAsyncCleanup(messaging.stop)
        self.addAsyncCleanup(self.runtime.stop)
        messaging.start()
        self.runtime.start()

    async def connect(self, connection_id: int = 1) -> None:
        self.sessions.put_nowait(
            Connected(connection_id, "local", {"appID": "EWL", "interfaceRevision": 3})
        )
        await self.api.wait_until_ready(timeout=1)

    async def request(self) -> Request:
        return await asyncio.wait_for(self.outgoing.get(), timeout=1)

    async def test_invalid_probe_metadata_cannot_enable_commands(self) -> None:
        async with aclosing(self.api.stream_sessions()) as sessions, asyncio.timeout(1):
            await anext(sessions)
            probe: JsonValue = {"appID": "EWL", "interfaceRevision": 3, "build": "bad"}
            with self.assertLogs("wavelink_adapter.runtime", level="WARNING"):
                self.sessions.put_nowait(Connected(1, "local", probe))
                self.assertEqual((await anext(sessions)).phase, "restoring")
                self.assertEqual((await anext(sessions)).phase, "disconnected")
            with self.assertRaises(WaveLinkDisconnectedError):
                await self.api.get_channels()
            await self.connect(2)
            self.assertTrue(self.api.is_ready)

    async def test_deep_extensions_do_not_break_cache_or_session(self) -> None:
        await self.connect()
        value: JsonValue = None
        for _ in range(540):
            value = [value]
        channel: JsonValue = {"id": "bad", "extension": value}
        read = asyncio.create_task(self.api.get_channels())
        request = await self.request()
        self.incoming.put_nowait(
            Response(1, request.request_id, {"channels": [channel]})
        )
        with self.assertRaisesRegex(WaveLinkProtocolError, "getChannels result"):
            await read
        self.assertEqual(self.api.snapshot.channels, ())

        received: list[Channel] = []
        done = asyncio.Event()
        self.api.on_typed("channelChanged", received.append)
        self.api.on("after", lambda _: done.set())
        with self.assertLogs("wavelink_adapter.runtime", level="WARNING"):
            self.notifications.put_nowait(Notification(1, "channelChanged", channel))
            self.notifications.put_nowait(
                Notification(1, "channelChanged", {"id": "ok"})
            )
            self.notifications.put_nowait(Notification(1, "after", {}))
            await asyncio.wait_for(done.wait(), timeout=1)
        self.assertEqual(received, [Channel("ok")])
        self.assertEqual(self.api.snapshot.channels, (Channel("ok"),))
        self.assertTrue(self.api.is_ready)

    async def test_readiness_and_shutdown_do_not_queue_commands(self) -> None:
        self.assertFalse(self.api.is_ready)
        with self.assertRaises(WaveLinkDisconnectedError):
            await self.api.set_mix_mute("monitor", True)
        with self.assertRaises(WaveLinkTimeoutError):
            await self.api.wait_until_ready(timeout=0.01)
        await self.connect()
        self.assertTrue(self.api.is_ready)
        self.assertEqual(self.api.snapshot.application_info, ApplicationInfo("EWL", 3))
        self.assertTrue(self.outgoing.empty())
        pending = asyncio.create_task(self.api.get_channels())
        await self.request()
        await self.runtime.stop()
        with self.assertRaises(WaveLinkDisconnectedError):
            await pending
        with self.assertRaises(WaveLinkDisconnectedError):
            self.api.on("any", print)
        self.assertFalse(self.api.is_ready)
        self.assertEqual(self.api.snapshot, StateSnapshot())

    async def test_snapshot_and_handlers_follow_the_same_session(self) -> None:
        await self.connect()
        read = asyncio.create_task(self.api.get_channels())
        request = await self.request()
        self.incoming.put_nowait(
            Response(
                1, request.request_id, {"channels": [{"id": "mic", "name": "Mic"}]}
            )
        )
        channels = await read
        assert_type(channels, list[Channel])
        channels[0].name = "caller"
        before = self.api.snapshot
        self.assertEqual(before.channels, (Channel("mic", name="Mic"),))

        received: list[object] = []
        done = asyncio.Event()

        def typed(channel: Channel) -> None:
            received.extend([channel, self.api.snapshot.channels])

        def raw(params: object) -> None:
            received.append(params)
            done.set()

        self.api.on_typed("channelChanged", typed)
        self.api.on("channelChanged", raw)
        event = Notification(1, "channelChanged", {"id": "mic", "isMuted": True})
        self.notifications.put_nowait(event)
        await asyncio.wait_for(done.wait(), timeout=1)
        updated = Channel("mic", name="Mic", is_muted=True)
        self.assertEqual(received, [updated, (updated,), event.params])
        self.assertIsNone(before.channels[0].is_muted)
        self.assertTrue(self.api.off_typed("channelChanged", typed))
        self.assertTrue(self.api.off("channelChanged", raw))
        self.assertTrue(self.outgoing.empty())

    async def test_stream_lifetime_is_independent_of_server_subscription(self) -> None:
        await self.connect()
        async with aclosing(self.api.stream_level_meters(queue_size=1)) as stream:
            pending = asyncio.ensure_future(anext(stream))
            await asyncio.sleep(0)
            self.assertTrue(self.outgoing.empty())
            subscribe = asyncio.create_task(
                self.api.subscribe_level_meter("channel", "mic")
            )
            request = await self.request()
            self.incoming.put_nowait(Response(1, request.request_id, request.params))
            await subscribe
            self.notifications.put_nowait(Notification(1, "levelMeterChanged", {}))
            self.assertEqual(await asyncio.wait_for(pending, 1), LevelMeterChanged())

        self.sessions.put_nowait(Disconnected(1, "lost", 1))
        self.sessions.put_nowait(Connected(2, "local", None))
        restore = await self.request()
        self.assertEqual(
            (restore.connection_id, restore.method, restore.params),
            (2, "setSubscription", request.params),
        )
        self.incoming.put_nowait(Response(2, restore.request_id, restore.params))
        await self.api.wait_until_ready(timeout=1)
        self.assertIsNone(self.api.snapshot.level_meters)
        self.assertTrue(self.outgoing.empty())

    async def test_dynamic_calls_keep_registered_contracts_and_json_extensions(
        self,
    ) -> None:
        await self.connect()
        with self.assertRaisesRegex(WaveLinkSchemaError, "setChannel params"):
            await self.api.call("setChannel", {"id": "mic"})
        self.assertTrue(self.outgoing.empty())
        update = ChannelUpdate("mic", is_muted=False)
        command = asyncio.create_task(self.api.call("setChannel", update))
        request = await self.request()
        self.assertEqual(request.params, update.to_dict())
        self.incoming.put_nowait(Response(1, request.request_id, request.params))
        self.assertEqual(await command, update)
        self.assertEqual(self.api.snapshot.channels, ())

        extension = asyncio.create_task(self.api.call("extension", [5], timeout=1))
        request = await self.request()
        self.assertEqual(request.params, [5])
        self.incoming.put_nowait(Response(1, request.request_id, {"ok": True}))
        self.assertEqual(await extension, {"ok": True})

    async def test_rpc_and_protocol_errors_retain_diagnostics(self) -> None:
        await self.connect()
        command = asyncio.create_task(self.api.set_channel_level("mic", 0.6))
        request = await self.request()
        self.incoming.put_nowait(
            Response(
                1,
                request.request_id,
                error={
                    "code": -32602,
                    "message": "rejected",
                    "data": {"field": "level"},
                },
            )
        )
        with self.assertRaises(WaveLinkRpcError) as raised:
            await command
        error = raised.exception
        self.assertEqual(
            (error.method, error.request_id), ("setChannel", request.request_id)
        )
        self.assertEqual(
            (error.code, error.message, error.data),
            (-32602, "rejected", {"field": "level"}),
        )

        read = asyncio.create_task(self.api.get_mixes())
        request = await self.request()
        self.incoming.put_nowait(Response(1, request.request_id, {"mixes": "invalid"}))
        with self.assertRaisesRegex(
            WaveLinkProtocolError, "getMixes result"
        ) as invalid:
            await read
        self.assertIsNotNone(invalid.exception.__cause__)

        for failure, expected in (
            (InvalidResponse, WaveLinkProtocolError),
            (SendFailed, WaveLinkSendError),
        ):
            read = asyncio.create_task(self.api.get_mixes())
            request = await self.request()
            self.incoming.put_nowait(failure(1, request.request_id, "failure details"))
            with self.assertRaisesRegex(expected, "failure details"):
                await read

    async def test_timeout_and_cancellation_are_distinct(self) -> None:
        await self.connect()
        with self.assertRaises(WaveLinkTimeoutError):
            await self.api.call("slow", timeout=0.05)
        self.assertTrue((await self.request()).cancelled.is_set())
        pending = asyncio.create_task(self.api.get_application_info())
        request = await self.request()
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertTrue(request.cancelled.is_set())
        self.assertTrue(self.outgoing.empty())
