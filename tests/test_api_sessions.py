from __future__ import annotations

import asyncio
import unittest
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import FrozenInstanceError
from typing import Any, assert_type, cast
from unittest.mock import AsyncMock

from wavelink_adapter.api import (
    Channel,
    JsonValue,
    RestorationResult,
    SessionStatus,
    StateSnapshot,
    WaveLinkAPI,
    WaveLinkDisconnectedError,
)
from wavelink_adapter.messaging import MessagingPort, RpcError
from wavelink_adapter.protocol import Protocol
from wavelink_adapter.runtime import Runtime
from wavelink_adapter.transport import (
    Connected,
    ConnectionFailed,
    Disconnected,
    Notification,
    Request,
    SessionEvent,
)


class APISessionStreamTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sessions: asyncio.Queue[SessionEvent] = asyncio.Queue()
        notifications: asyncio.Queue[Notification] = asyncio.Queue()
        messaging = AsyncMock(spec_set=MessagingPort)
        messaging.next_session_event.side_effect = self.sessions.get
        messaging.next_notification.side_effect = notifications.get
        self.rpc = messaging.call
        self.runtime = Runtime(Protocol(messaging).port)
        self.api = WaveLinkAPI(self.runtime.port)
        self.runtime.start()
        self.addAsyncCleanup(self.runtime.stop)

    def connect(self, connection_id: int) -> None:
        probe: JsonValue = {"appID": "EWL", "interfaceRevision": 3}
        self.sessions.put_nowait(Connected(connection_id, "local", probe))

    async def expect(
        self, stream: AsyncIterator[SessionStatus], phase: str
    ) -> SessionStatus:
        status = await asyncio.wait_for(anext(stream), timeout=1)
        self.assertEqual(status.phase, phase)
        self.assertEqual(status.is_ready, phase == "ready")
        return status

    async def test_ready_consumer_can_refresh_after_each_connection(self) -> None:
        self.rpc.side_effect = [
            {"channels": [{"id": "mic"}]},
            {"channels": [{"id": "music"}]},
        ]
        async with aclosing(self.api.stream_sessions()) as stream:
            initial = await self.expect(stream, "disconnected")
            self.assertEqual(initial, self.api.session)
            self.assertIsNone(initial.connection_id)
            with self.assertRaises(FrozenInstanceError):
                cast(Any, initial).phase = "ready"
            self.sessions.put_nowait(ConnectionFailed("offline"))
            failed = await self.expect(stream, "failed")
            self.assertEqual(failed.reason, "offline")
            self.connect(1)
            await self.expect(stream, "restoring")
            first = await self.expect(stream, "ready")
            self.assertEqual(first.restoration, ())
            await self.api.get_channels()
            before = self.api.snapshot

            self.sessions.put_nowait(Disconnected(1, "lost", 1))
            lost = await self.expect(stream, "disconnected")
            self.assertEqual((lost.connection_id, lost.reason), (1, "lost"))
            self.assertEqual(self.api.snapshot, StateSnapshot())
            self.connect(2)
            await self.expect(stream, "restoring")
            second = await self.expect(stream, "ready")
            self.assertEqual(second.connection_id, 2)
            self.assertEqual(second, self.api.session)
            self.assertEqual(self.api.snapshot.channels, ())
            self.assertEqual(await self.api.get_channels(), [Channel("music")])
            self.assertEqual(before.channels, (Channel("mic"),))

    async def test_partial_restoration_is_reported_for_only_one_session(self) -> None:
        release = asyncio.Event()

        async def reply(
            method: str,
            params: JsonValue,
            *,
            expected_connection_id: int,
            **kwargs: object,
        ) -> JsonValue:
            if method == "setPluginInfo":
                if expected_connection_id == 2:
                    await release.wait()
                return {}
            if expected_connection_id == 2 and isinstance(params, dict):
                meter = params.get("levelMeterChanged")
                if isinstance(meter, dict) and meter["id"] == "mic":
                    raise RpcError(
                        Request(2, 3, method),
                        {"code": -32602, "message": "unknown meter"},
                    )
            return params

        self.rpc.side_effect = reply
        self.connect(1)
        initial = await self.api.wait_until_ready(timeout=1)
        assert_type(initial, SessionStatus)
        await self.api.set_plugin_info(["SD"])
        await self.api.subscribe_focused_app()
        await self.api.subscribe_level_meter("channel", "mic", sub_id="stream")
        await self.api.subscribe_level_meter("mix", "monitor")

        async with aclosing(self.api.stream_sessions()) as stream:
            self.assertEqual(await self.expect(stream, "ready"), initial)
            self.sessions.put_nowait(Disconnected(1, "lost", 4))
            await self.expect(stream, "disconnected")
            self.connect(2)
            restoring = await self.expect(stream, "restoring")
            self.assertEqual(restoring.connection_id, 2)
            self.assertFalse(self.api.is_ready)
            with self.assertRaises(WaveLinkDisconnectedError):
                await self.api.get_channels()
            with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
                release.set()
                partial = await self.api.wait_until_ready(timeout=1)
            self.assertEqual(await self.expect(stream, "ready"), partial)
            self.assertEqual(partial, self.api.session)
            failure = RestorationResult(
                "levelMeterChanged", "channel", "mic", "stream", "unknown meter", -32602
            )
            self.assertEqual(
                partial.restoration,
                (
                    RestorationResult("setPluginInfo"),
                    RestorationResult("focusedAppChanged"),
                    failure,
                    RestorationResult("levelMeterChanged", "mix", "monitor"),
                ),
            )
            self.assertEqual(partial.failures, (failure,))

            self.sessions.put_nowait(Disconnected(2, "lost", 4))
            await self.expect(stream, "disconnected")
            self.connect(3)
            await self.expect(stream, "restoring")
            recovered = await self.expect(stream, "ready")
            self.assertEqual(recovered.connection_id, 3)
            self.assertEqual(len(recovered.restoration), 4)
            self.assertEqual(recovered.failures, ())
            self.assertEqual(partial.failures, (failure,))

    async def test_interrupted_restore_never_announces_a_ready_session(self) -> None:
        self.connect(1)
        await self.api.wait_until_ready(timeout=1)
        self.rpc.side_effect = [
            {"focusedAppChanged": {"isEnabled": True}},
            ConnectionError("connection changed"),
            TimeoutError(),
        ]
        await self.api.subscribe_focused_app()
        async with aclosing(self.api.stream_sessions()) as stream:
            await self.expect(stream, "ready")
            self.sessions.put_nowait(Disconnected(1, "lost", 1))
            await self.expect(stream, "disconnected")
            self.connect(2)
            await self.expect(stream, "restoring")
            interrupted = await self.expect(stream, "disconnected")
            self.assertEqual(interrupted.connection_id, 2)
            self.assertEqual(interrupted.reason, "connection changed")
            self.assertFalse(self.api.is_ready)
            self.sessions.put_nowait(Disconnected(2, "late disconnect", 0))
            with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
                self.connect(3)
                await self.expect(stream, "restoring")
                ready = await self.expect(stream, "ready")
            self.assertEqual(ready.connection_id, 3)
            self.assertEqual(
                ready.failures,
                (RestorationResult("focusedAppChanged", error="TimeoutError"),),
            )

    async def test_slow_stream_keeps_latest_status_and_terminal_stop(self) -> None:
        with self.assertRaises(ValueError):
            await anext(self.api.stream_sessions(queue_size=0))
        async with (
            aclosing(self.api.stream_sessions(queue_size=1)) as slow,
            aclosing(self.api.stream_sessions()) as fast,
        ):
            for stream in (slow, fast):
                await self.expect(stream, "disconnected")
            with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
                self.connect(1)
                await self.expect(fast, "restoring")
                ready = await self.expect(fast, "ready")
            self.assertEqual(await self.expect(slow, "ready"), ready)
            self.sessions.put_nowait(Disconnected(1, "lost", 0))
            await self.expect(fast, "disconnected")
            with self.assertLogs("wavelink_adapter.runtime", "WARNING"):
                await self.runtime.stop()
            for stream in (slow, fast):
                self.assertEqual(await self.expect(stream, "stopped"), self.api.session)
                with self.assertRaises(StopAsyncIteration):
                    await asyncio.wait_for(anext(stream), timeout=1)
