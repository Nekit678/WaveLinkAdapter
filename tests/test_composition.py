from __future__ import annotations

import asyncio
import gc
import json
import unittest
import weakref
from contextlib import aclosing
from typing import Any, assert_type
from unittest.mock import AsyncMock, Mock, patch

import websockets
from websockets.asyncio.server import ServerConnection

from tests.test_transport import (
    ADDRESS,
    OTHER,
    FakeWaveLinkSocket,
    pause_close,
)
from wavelink_adapter import WaveLinkAdapter
from wavelink_adapter.api import (
    ApplicationInfo,
    Channel,
    RestorationResult,
    WaveLinkAPI,
    WaveLinkDisconnectedError,
    WaveLinkTimeoutError,
)
from wavelink_adapter.runtime import Runtime
from wavelink_adapter.transport import Transport, TransportStopped


class CompositionTests(unittest.IsolatedAsyncioTestCase):
    def test_invalid_configuration_fails_before_discovery(self) -> None:
        invalid: Any = [ADDRESS]
        with self.assertRaisesRegex(TypeError, "addresses"):
            WaveLinkAdapter(addresses=invalid)
        discovery = Mock()
        with self.assertRaisesRegex(ValueError, "queue_size"):
            WaveLinkAdapter(addresses=discovery, queue_size=0)
        with self.assertRaisesRegex(ValueError, "timeout"):
            WaveLinkAdapter(addresses=discovery, rpc_timeout=0)
        discovery.assert_not_called()

    async def test_real_socket_probe_typed_call_and_shutdown(self) -> None:
        methods: list[str] = []
        closed = asyncio.Event()

        async def handler(socket: ServerConnection) -> None:
            for result in (
                {"appID": "EWL", "interfaceRevision": 3},
                {"channels": [{"id": "mic", "isMuted": True}]},
            ):
                request = json.loads(await socket.recv())
                methods.append(request["method"])
                reply = {"jsonrpc": "2.0", "id": request["id"], "result": result}
                await socket.send(json.dumps(reply))
            await socket.wait_closed()
            closed.set()

        async with (
            asyncio.timeout(3),
            websockets.serve(handler, "127.0.0.1", 0) as server,
        ):
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            async with WaveLinkAdapter(
                addresses=lambda: [address], auto_reconnect=False
            ) as api:
                assert_type(api, WaveLinkAPI)
                session = await api.wait_until_ready(timeout=1)
                self.assertEqual(session.address, address)
                self.assertEqual(
                    api.snapshot.application_info, ApplicationInfo("EWL", 3)
                )
                channel = Channel("mic", is_muted=True)
                self.assertEqual(await api.get_channels(), [channel])
                self.assertEqual(api.snapshot.channels, (channel,))
            await closed.wait()
            self.assertEqual(api.session.phase, "stopped")
            self.assertIsNone(api.session.address)
            self.assertEqual(methods, ["getApplicationInfo", "getChannels"])

    async def test_nested_context_keeps_outer_session_after_inner_error(self) -> None:
        socket = FakeWaveLinkSocket()
        connect = AsyncMock(return_value=socket)
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS])
        with patch("websockets.connect", connect):
            async with adapter as outer:
                session = await outer.wait_until_ready(timeout=1)
                with self.assertRaisesRegex(ValueError, "inner"):
                    async with adapter as inner:
                        self.assertIs(inner, outer)
                        raise ValueError("inner")
                self.assertEqual(outer.session, session)
                self.assertEqual(
                    await outer.get_application_info(), ApplicationInfo("EWL", 1)
                )
                self.assertFalse(socket.closed)
        connect.assert_awaited_once()
        self.assertTrue(socket.closed)

    async def test_default_discovery_and_probe_precede_ready(self) -> None:
        wrong = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        await wrong.respond(0, {"appID": "other", "interfaceRevision": 3})
        socket = FakeWaveLinkSocket(ignored_methods={"getChannels"})
        connect = AsyncMock(side_effect=[wrong, socket])
        with (
            patch(
                "wavelink_adapter.wave_link._ws_info_paths", return_value=()
            ) as paths,
            patch("websockets.connect", connect),
        ):
            adapter = WaveLinkAdapter(rpc_timeout=0.02)
            paths.assert_not_called()
            with self.assertRaises(WaveLinkDisconnectedError):
                await adapter.api.get_channels()
            async with adapter as api:
                self.assertIs(api, adapter.api)
                self.assertIs(await adapter.start(), api)
                await api.wait_until_ready(timeout=1)
                self.assertTrue(wrong.closed)
                self.assertEqual(
                    [c.args[0] for c in connect.await_args_list], [ADDRESS, OTHER]
                )
                with self.assertRaises(WaveLinkTimeoutError):
                    await api.get_channels()
            self.assertTrue(socket.closed)
            await adapter.stop()
            with self.assertRaises(WaveLinkDisconnectedError):
                await adapter.start()

    async def test_reconnect_keeps_the_api_and_restores_plugin_info(self) -> None:
        first, second = FakeWaveLinkSocket(), FakeWaveLinkSocket()
        addresses = Mock(side_effect=[[ADDRESS], [OTHER]])
        adapter = WaveLinkAdapter(addresses=addresses, reconnect_initial_delay=0.01)
        connect = AsyncMock(side_effect=[first, second])
        with patch("websockets.connect", connect):
            async with (
                asyncio.timeout(2),
                adapter as api,
                aclosing(api.stream_sessions()) as sessions,
            ):
                await api.wait_until_ready()
                await api.set_plugin_info(["SD"])
                initial = await anext(sessions)
                self.assertEqual(initial.connection_id, 1)
                self.assertEqual(initial.address, ADDRESS)
                await first.remote_close()
                lost = await anext(sessions)
                self.assertEqual(lost.phase, "disconnected")
                self.assertIsNone(lost.address)
                restoring = await anext(sessions)
                self.assertEqual(restoring.phase, "restoring")
                self.assertEqual(restoring.address, OTHER)
                ready = await api.wait_until_ready()
                self.assertEqual(ready.connection_id, 2)
                self.assertEqual(ready.address, OTHER)
                self.assertEqual(
                    ready.restoration, (RestorationResult("setPluginInfo"),)
                )
                self.assertIs(api, adapter.api)
                self.assertEqual(second.sent, first.sent)
                self.assertEqual(connect.await_args_list[-1].args[0], OTHER)
        self.assertTrue(first.closed and second.closed)

    async def test_reconnect_reserves_notification_capacity_for_new_session(
        self,
    ) -> None:
        first = FakeWaveLinkSocket()
        second = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        await second.respond(0, {"appID": "EWL", "interfaceRevision": 3})
        await second.notify("channelChanged", {"id": "new"})
        adapter = WaveLinkAdapter(
            addresses=lambda: [ADDRESS], queue_size=1, reconnect_initial_delay=0.01
        )
        started = asyncio.Event()
        received = asyncio.Event()

        async def hold(_: object) -> None:
            started.set()
            await asyncio.Event().wait()

        adapter.api.on("hold", hold)
        adapter.api.on_typed("channelChanged", lambda _: received.set())
        with patch("websockets.connect", AsyncMock(side_effect=[first, second])):
            async with asyncio.timeout(2), adapter as api:
                await api.wait_until_ready()
                await first.notify("hold", {})
                await started.wait()
                await first.notify("old", {})
                await first.remote_close()
                await received.wait()
                self.assertEqual(api.session.connection_id, 2)
                self.assertEqual(api.snapshot.channels, (Channel("new"),))

    async def test_stop_releases_socket_and_unread_notifications(self) -> None:
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS])
        socket = FakeWaveLinkSocket()
        reference = weakref.ref(socket)
        started = asyncio.Event()

        async def hold(_: object) -> None:
            started.set()
            await asyncio.Event().wait()

        adapter.api.on("hold", hold)
        with patch("websockets.connect", AsyncMock(return_value=socket)):
            async with asyncio.timeout(2), adapter as api:
                await api.wait_until_ready()
                await socket.notify("hold", {})
                await started.wait()
                await socket.notify("queued", {"image": "unread"})
                # The reply ensures the reader has processed the queued frame.
                await api.get_application_info()
        self.assertTrue(socket.closed)
        del socket
        gc.collect()
        self.assertEqual(api.session.phase, "stopped")
        with self.subTest("socket"):
            self.assertIsNone(reference())
        with self.subTest("unread frames"), self.assertRaises(TransportStopped):
            await adapter._transport.ports.notifications.get()

    async def test_stop_from_handler_interrupts_pending_call(self) -> None:
        socket = FakeWaveLinkSocket(ignored_methods={"getChannels"})
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS], rpc_timeout=None)
        stopped = asyncio.Event()

        async def shutdown(_: object) -> None:
            await adapter.stop()
            stopped.set()

        adapter.api.on("shutdown", shutdown)
        self.addAsyncCleanup(adapter.stop)
        with patch("websockets.connect", AsyncMock(return_value=socket)):
            async with asyncio.timeout(2):
                api = await adapter.start()
                await api.wait_until_ready()
                pending = asyncio.create_task(api.get_channels())
                while len(socket.sent) < 2:
                    await asyncio.sleep(0)
                await socket.notify("shutdown", None)
                await stopped.wait()
                self.assertTrue(socket.closed)
                with self.assertRaises(WaveLinkDisconnectedError):
                    await pending

    async def test_handler_can_await_adapter_stop_in_a_child_task(self) -> None:
        socket = FakeWaveLinkSocket()
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS])
        stopped = asyncio.Event()

        async def shutdown(_: object) -> None:
            await asyncio.create_task(adapter.stop())
            stopped.set()

        adapter.api.on("shutdown", shutdown)
        with patch("websockets.connect", AsyncMock(return_value=socket)):
            async with asyncio.timeout(2), adapter as api:
                await api.wait_until_ready()
                await socket.notify("shutdown", None)
                await stopped.wait()
                self.assertTrue(socket.closed)
                self.assertEqual(api.session.phase, "stopped")

    async def test_stop_disables_reconnect_before_waiting_for_handler(self) -> None:
        socket = FakeWaveLinkSocket()
        connect = AsyncMock(side_effect=[socket, FakeWaveLinkSocket()])
        adapter = WaveLinkAdapter(
            addresses=lambda: [ADDRESS], reconnect_initial_delay=0.01
        )
        started = asyncio.Event()
        cleaning_up = asyncio.Event()
        release = asyncio.Event()

        async def handler(_: object) -> None:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning_up.set()
                await release.wait()

        adapter.api.on("custom", handler)
        with patch("websockets.connect", connect):
            async with asyncio.timeout(2):
                api = await adapter.start()
                await api.wait_until_ready()
                await socket.notify("custom", None)
                await started.wait()
                stop = asyncio.create_task(adapter.stop())
                try:
                    await cleaning_up.wait()
                    self.assertEqual(api.session.phase, "stopped")
                    await socket.remote_close()
                    await asyncio.sleep(0.05)
                    self.assertFalse(stop.done())
                    connect.assert_awaited_once()
                finally:
                    release.set()
                    await stop

    async def test_immediate_stop_prevents_discovery(self) -> None:
        discovery = Mock(return_value=[])
        adapter = WaveLinkAdapter(addresses=discovery)
        await adapter.start()
        await adapter.stop()
        discovery.assert_not_called()
        self.assertEqual(adapter.api.session.phase, "stopped")

    async def test_failed_connection_without_retries_is_terminal(self) -> None:
        adapter = WaveLinkAdapter(addresses=list, auto_reconnect=False)
        async with (
            asyncio.timeout(2),
            aclosing(adapter.api.stream_sessions()) as sessions,
        ):
            self.assertEqual((await anext(sessions)).phase, "disconnected")
            async with adapter as api:
                with self.assertRaisesRegex(
                    WaveLinkDisconnectedError, "No candidate addresses"
                ):
                    await api.wait_until_ready()
                failed = await anext(sessions)
                self.assertEqual(failed.phase, "failed")
                terminal = await anext(sessions)
                self.assertEqual(terminal.phase, "stopped")
                self.assertEqual(terminal.reason, failed.reason)
                self.assertEqual(terminal, api.session)
                with self.assertRaisesRegex(
                    WaveLinkDisconnectedError, "No candidate addresses"
                ):
                    await api.wait_until_ready()

    async def test_partial_startup_failure_stops_the_session(self) -> None:
        before = asyncio.all_tasks()
        adapter = WaveLinkAdapter()
        with (
            patch.object(Transport, "start", side_effect=RuntimeError("start failed")),
            self.assertRaisesRegex(RuntimeError, "start failed"),
        ):
            await adapter.start()
        self.assertEqual(adapter.api.session.phase, "stopped")
        self.assertFalse(asyncio.all_tasks() - before)
        with self.assertRaises(WaveLinkDisconnectedError):
            await adapter.start()

    async def test_shutdown_error_does_not_leave_the_socket_open(self) -> None:
        socket = FakeWaveLinkSocket()
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS])
        self.addAsyncCleanup(adapter.stop)
        with (
            patch("websockets.connect", AsyncMock(return_value=socket)),
            patch.object(Runtime, "stop", side_effect=RuntimeError("stop failed")),
            self.assertRaisesRegex(RuntimeError, "stop failed"),
        ):
            async with adapter as api:
                await api.wait_until_ready(timeout=1)
        self.assertTrue(socket.closed)

    async def test_context_cancellation_closes_socket(self) -> None:
        socket = FakeWaveLinkSocket()
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS])

        async def run() -> None:
            async with adapter:
                await asyncio.Event().wait()

        with patch("websockets.connect", AsyncMock(return_value=socket)):
            task = asyncio.create_task(run())
            await asyncio.sleep(0)
            await adapter.api.wait_until_ready(timeout=1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(socket.closed)
        self.assertEqual(adapter.api.session.phase, "stopped")

    async def test_cancelling_stop_waits_for_socket_close(self) -> None:
        socket = FakeWaveLinkSocket()
        adapter = WaveLinkAdapter(addresses=lambda: [ADDRESS])
        self.addAsyncCleanup(adapter.stop)
        with (
            patch("websockets.connect", AsyncMock(return_value=socket)),
            pause_close(socket) as (closing, release),
        ):
            async with asyncio.timeout(2):
                api = await adapter.start()
                await api.wait_until_ready()
                stop = asyncio.create_task(adapter.stop())
                await closing.wait()
                for _ in range(3):
                    stop.cancel()
                    await asyncio.sleep(0)
                    self.assertFalse(stop.done())
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await stop
                self.assertTrue(socket.closed)
