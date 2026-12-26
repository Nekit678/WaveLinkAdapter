from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TypeVar
from unittest.mock import AsyncMock, Mock, patch

import websockets
from websockets.asyncio.server import ServerConnection

from wavelink_adapter.transport import (
    Connected,
    ConnectionFailed,
    Disconnected,
    InvalidResponse,
    JsonValue,
    Notification,
    Probe,
    Reader,
    Request,
    Response,
    SendFailed,
    Transport,
    TransportPorts,
    TransportStopped,
)
from wavelink_adapter.wave_link import WAVE_LINK_PROBE, discover_addresses

T = TypeVar("T")
ADDRESS = "ws://127.0.0.1:1884"
OTHER = "ws://127.0.0.1:1885"


class FakeWaveLinkSocket:
    """Answer the transport probe and echo method names unless a test takes over."""

    def __init__(
        self,
        *,
        ignored_methods: set[str] | None = None,
        failing_methods: set[str] | None = None,
    ) -> None:
        self.ignored_methods = ignored_methods or set()
        self.failing_methods = failing_methods or set()
        self.sent: list[dict[str, JsonValue]] = []
        self.incoming: asyncio.Queue[str | None] = asyncio.Queue()
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[str]:
        while (frame := await self.incoming.get()) is not None:
            yield frame

    async def send(self, raw: str) -> None:
        request = json.loads(raw)
        method = request["method"]
        if method in self.failing_methods:
            raise OSError("socket write failed")
        self.sent.append(request)
        if method in self.ignored_methods:
            return
        if method == "getApplicationInfo":
            await self.respond(request["id"], {"appID": "EWL", "interfaceRevision": 1})
        else:
            await self.respond(request["id"], {"method": method})

    async def _frame(self, **fields: JsonValue) -> None:
        await self.incoming.put(json.dumps({"jsonrpc": "2.0", **fields}))

    async def respond(self, request_id: int, result: JsonValue) -> None:
        await self._frame(id=request_id, result=result)

    async def respond_error(
        self, request_id: int, code: int, message: str, data: JsonValue
    ) -> None:
        error: JsonValue = {"code": code, "message": message, "data": data}
        await self._frame(id=request_id, error=error)

    async def notify(self, method: str, params: JsonValue) -> None:
        await self._frame(method=method, params=params)

    async def remote_close(self) -> None:
        await self.incoming.put(None)

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            await self.remote_close()


async def receive(port: Reader[T]) -> T:
    return await asyncio.wait_for(port.get(), timeout=2)


@contextmanager
def pause_close(
    socket: FakeWaveLinkSocket,
) -> Iterator[tuple[asyncio.Event, asyncio.Event]]:
    closing = asyncio.Event()
    release = asyncio.Event()
    original_close = socket.close

    async def delayed_close() -> None:
        closing.set()
        await release.wait()
        await original_close()

    with patch.object(socket, "close", delayed_close):
        try:
            yield closing, release
        finally:
            release.set()


class PausedSocket(FakeWaveLinkSocket):
    """Block one socket write until the test has filled the outgoing queue."""

    def __init__(self) -> None:
        super().__init__()
        self.started = asyncio.Event()
        self.resume = asyncio.Event()
        self.transport = Mock(spec=asyncio.Transport)
        self.transport.abort.side_effect = self._abort

    def _abort(self) -> None:
        self.closed = True
        self.incoming.put_nowait(None)

    async def wait_closed(self) -> None:
        assert self.closed

    async def send(self, raw: str) -> None:
        if json.loads(raw)["method"] == "blocked":
            self.started.set()
            await self.resume.wait()
        await super().send(raw)


class DiscoveryTests(unittest.TestCase):
    def test_windows_and_wsl_ports_precede_fallback_without_duplicates(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            local = Path(temp) / "local"
            mounts = Path(temp) / "mnt"
            wsl = mounts / "c/Users/test/AppData/Local"
            for root, suffix, contents in (
                (local, "_g54w8ztgkx496", '{"port":"2100"}'),
                (local, ".other", '{"port":1886}'),
                (local, ".broken", "{"),
                (local, ".bool", '{"port":true}'),
                (local, ".fraction", '{"port":2222.1}'),
                (local, ".large", '{"port":65536}'),
                (wsl, ".duplicate", '{"port":2100}'),
                (wsl, ".custom", '{"port":2200}'),
            ):
                folder = root / "Packages" / f"Elgato.WaveLink{suffix}" / "LocalState"
                folder.mkdir(parents=True)
                (folder / "ws-info.json").write_text(contents, encoding="utf-8")

            with (
                patch.dict(os.environ, LOCALAPPDATA=str(local)),
                patch("wavelink_adapter.wave_link.Path", side_effect=[local, mounts]),
            ):
                addresses = discover_addresses()

        ports = [2100, 1886, 2200, 1884, 1885, *range(1887, 1894)]
        self.assertEqual(addresses, [f"ws://127.0.0.1:{port}" for port in ports])

    def test_probe_rejects_unexpected_or_unsupported_services(self) -> None:
        for revision in (None, True, 0, "0", -1, 1.5, "invalid"):
            with self.subTest(revision=revision), self.assertRaises(ValueError):
                WAVE_LINK_PROBE.validate(
                    {"appID": "EWL", "interfaceRevision": revision}
                )
        WAVE_LINK_PROBE.validate({"appID": "EWL", "interfaceRevision": "2"})

    def test_probe_rejects_invalid_websocket_settings(self) -> None:
        with self.assertRaisesRegex(ValueError, "origin"):
            Probe("check", lambda _: None, origin="custom://\r\n")
        for size in (0, -1, True):
            with (
                self.subTest(size=size),
                self.assertRaisesRegex(ValueError, "max_size"),
            ):
                Probe("check", lambda _: None, max_size=size)


class TransportTests(unittest.IsolatedAsyncioTestCase):
    def start(
        self, transport: Transport, *attempts: FakeWaveLinkSocket | OSError
    ) -> TransportPorts:
        if attempts:
            connector = AsyncMock(side_effect=attempts)
            self.enterContext(patch("websockets.connect", connector))
        self.addAsyncCleanup(transport.stop)
        transport.start()
        return transport.ports

    async def connected(
        self, socket: FakeWaveLinkSocket, *, size: int = 1
    ) -> Transport:
        transport = Transport(
            lambda: [ADDRESS], WAVE_LINK_PROBE, queue_size=size, auto_reconnect=False
        )
        ports = self.start(transport, socket)
        self.assertIsInstance(await receive(ports.session_events), Connected)
        return transport

    async def test_real_websocket_origin_probe_and_out_of_order_responses(self) -> None:
        received = []
        error: dict[str, JsonValue] = {
            "code": -32602,
            "message": "bad params",
            "data": {"field": "id"},
        }

        async def handler(socket: ServerConnection) -> None:
            assert socket.request is not None
            received.append(socket.request.headers["Origin"])
            received.append(json.loads(await socket.recv()))
            await socket.send('{"jsonrpc":"2.0","method":"beforeVerification"}')
            await socket.send('{"jsonrpc":"2.0","id":9,"result":false}')
            await socket.send('{"jsonrpc":"2.0","id":0,"result":"ready"}')
            received.append(json.loads(await socket.recv()))
            received.append(json.loads(await socket.recv()))
            await socket.send(json.dumps({"jsonrpc": "2.0", "id": 2, "error": error}))
            await socket.send(b'{"jsonrpc":"2.0","id":1,"result":null}')
            await socket.send('{"jsonrpc":"2.0","method":"unknown","params":[1,2]}')

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            probe = Probe(
                "check",
                lambda result: self.assertEqual(result, "ready"),
                [1],
                origin="custom://",
            )
            ports = self.start(
                Transport(lambda: [address], probe, auto_reconnect=False)
            )
            self.assertEqual(
                await receive(ports.session_events), Connected(1, address, "ready")
            )
            await ports.outgoing.put(Request(1, 1, "one"))
            await ports.outgoing.put(Request(1, 2, "two", {"id": "микрофон"}))
            self.assertEqual(await receive(ports.incoming), Response(1, 2, error=error))
            self.assertEqual(await receive(ports.incoming), Response(1, 1, result=None))
            self.assertEqual(
                await receive(ports.notifications), Notification(1, "unknown", [1, 2])
            )
            event = await receive(ports.session_events)
            assert isinstance(event, Disconnected)
            self.assertEqual(event.incoming_count, 2)

        self.assertEqual(
            received,
            [
                "custom://",
                {"jsonrpc": "2.0", "id": 0, "method": "check", "params": [1]},
                {"jsonrpc": "2.0", "id": 1, "method": "one", "params": None},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "two",
                    "params": {"id": "микрофон"},
                },
            ],
        )

    async def test_get_sounds_with_artwork_exceeding_one_mib(self) -> None:
        image: JsonValue = {"imgData": "A" * (64 * 1024), "isUserImage": True}
        result: JsonValue = {
            "sounds": [
                {
                    "id": str(i),
                    "friendlyName": "Bell",
                    "isPlaying": False,
                    "categoryId": None,
                    "image": image,
                }
                for i in range(16)
            ]
        }

        async def handler(socket: ServerConnection) -> None:
            assert socket.request is not None
            self.assertEqual(socket.request.headers["Origin"], "streamdeck://")
            await socket.recv()
            await socket.send(
                '{"jsonrpc":"2.0","id":0,"result":{"appID":"EWL","interfaceRevision":3}}'
            )
            request = json.loads(await socket.recv())
            await socket.send(
                json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result})
            )

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            ports = self.start(
                Transport(lambda: [address], WAVE_LINK_PROBE, auto_reconnect=False)
            )
            self.assertIsInstance(await receive(ports.session_events), Connected)
            await ports.outgoing.put(Request(1, 1, "getSounds"))
            event = await receive(ports.session_events)
            assert isinstance(event, Disconnected)
            self.assertEqual(event.incoming_count, 1, event.reason)
            self.assertEqual(await receive(ports.incoming), Response(1, 1, result))

    async def test_ports_are_one_way_and_wrong_service_only_gets_probe(self) -> None:
        wrong = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        good = FakeWaveLinkSocket()
        transport = Transport(lambda: [ADDRESS, OTHER], WAVE_LINK_PROBE)
        ports = self.start(transport, wrong, good)
        for port in (ports.incoming, ports.notifications, ports.session_events):
            self.assertEqual(
                [name for name in dir(port) if not name.startswith("_")], ["get"]
            )
        self.assertEqual(
            [name for name in dir(ports.outgoing) if not name.startswith("_")], ["put"]
        )
        with self.assertRaises(ConnectionError):
            await ports.outgoing.put(Request(1, 1, "tooEarly"))
        await wrong.respond(0, {"appID": "other", "interfaceRevision": 1})
        self.assertEqual(
            await receive(ports.session_events),
            Connected(1, OTHER, {"appID": "EWL", "interfaceRevision": 1}),
        )
        self.assertTrue(wrong.closed)
        await ports.outgoing.put(Request(1, 1, "getChannels"))
        await receive(ports.incoming)
        self.assertEqual([msg["method"] for msg in wrong.sent], ["getApplicationInfo"])
        self.assertEqual(good.sent[-1]["method"], "getChannels")

    async def test_exhausted_candidates_report_each_failure_and_stop(self) -> None:
        silent = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        transport = Transport(
            lambda: [ADDRESS, OTHER],
            WAVE_LINK_PROBE,
            auto_reconnect=False,
            probe_timeout=0.02,
        )
        ports = self.start(transport, ConnectionRefusedError("refused"), silent)
        event = await receive(ports.session_events)
        assert isinstance(event, ConnectionFailed)
        self.assertIn(ADDRESS, event.reason)
        self.assertIn("refused", event.reason)
        self.assertIn(OTHER, event.reason)
        self.assertIn("TimeoutError", event.reason)
        self.assertTrue(silent.closed)
        with self.assertRaises(TransportStopped):
            await receive(ports.session_events)

    async def test_invalid_address_source_reports_failure_and_retries(self) -> None:
        addresses = Mock(side_effect=[ValueError("invalid port"), [ADDRESS]])
        transport = Transport(addresses, WAVE_LINK_PROBE, reconnect_initial_delay=0.01)
        ports = self.start(transport, FakeWaveLinkSocket())
        self.assertEqual(
            await receive(ports.session_events),
            ConnectionFailed("ValueError: invalid port"),
        )
        self.assertIsInstance(await receive(ports.session_events), Connected)
        await transport.stop()

    async def test_full_notifications_do_not_delay_response_or_disconnect(self) -> None:
        socket = FakeWaveLinkSocket(ignored_methods={"getChannels", "setChannel"})
        ports = (await self.connected(socket)).ports
        await ports.outgoing.put(Request(1, 1, "getChannels"))
        await ports.outgoing.put(Request(1, 2, "setChannel"))
        async with asyncio.timeout(2):
            while len(socket.sent) < 3:
                await asyncio.sleep(0)
        with self.assertLogs("wavelink_adapter.transport", "WARNING") as logs:
            await socket.notify("levelMeterChanged", {"n": 1})
            await socket.notify("levelMeterChanged", {"n": 2})
            await socket.notify("channelChanged", {"id": "queued-channel"})
            await socket.respond(1, {"channels": [{"id": "channel"}]})
            await socket.remote_close()
            event = await receive(ports.session_events)
        self.assertIn("levelMeterChanged", logs.output[0])
        self.assertIn("channelChanged", logs.output[1])
        self.assertNotIn("queued-channel", logs.output[1])
        assert isinstance(event, Disconnected)
        self.assertEqual((event.connection_id, event.incoming_count), (1, 1))
        self.assertEqual(
            await receive(ports.incoming),
            Response(1, 1, {"channels": [{"id": "channel"}]}),
        )
        self.assertEqual(
            await receive(ports.notifications),
            Notification(1, "levelMeterChanged", {"n": 1}),
        )
        with self.assertRaises(TransportStopped):
            await receive(ports.notifications)

    async def test_malformed_reply_reports_its_id_without_losing_next_reply(
        self,
    ) -> None:
        socket = FakeWaveLinkSocket(ignored_methods={"read"})
        ports = (await self.connected(socket, size=2)).ports
        await ports.outgoing.put(Request(1, 1, "read"))
        await ports.outgoing.put(Request(1, 2, "read"))
        async with asyncio.timeout(2):
            while len(socket.sent) < 3:
                await asyncio.sleep(0)
        await socket.incoming.put('{"jsonrpc":"2.0","id":1}')
        await socket.respond(2, None)
        failure = await receive(ports.incoming)
        assert isinstance(failure, InvalidResponse)
        self.assertEqual((failure.connection_id, failure.request_id), (1, 1))
        self.assertIn("result", failure.reason)
        self.assertIn("error", failure.reason)
        self.assertEqual(await receive(ports.incoming), Response(1, 2, result=None))
        await socket.remote_close()
        event = await receive(ports.session_events)
        assert isinstance(event, Disconnected)
        self.assertEqual(event.incoming_count, 2)

    async def test_malformed_probe_rejects_candidate_without_waiting_for_timeout(
        self,
    ) -> None:
        wrong = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        good = FakeWaveLinkSocket()
        await wrong.incoming.put('{"jsonrpc":"2.0","id":0}')
        transport = Transport(lambda: [ADDRESS, OTHER], WAVE_LINK_PROBE)
        ports = self.start(transport, wrong, good)
        event = await receive(ports.session_events)
        assert isinstance(event, Connected)
        self.assertEqual(event.address, OTHER)
        self.assertTrue(wrong.closed)
        await ports.outgoing.put(Request(1, 1, "read"))
        self.assertEqual(
            await receive(ports.incoming), Response(1, 1, {"method": "read"})
        )

    async def test_malformed_response_envelopes_are_distinct_from_rpc_errors(
        self,
    ) -> None:
        socket = FakeWaveLinkSocket(ignored_methods={"read"})
        ports = (await self.connected(socket)).ports
        bodies: list[dict[str, JsonValue]] = [
            {"jsonrpc": "1.0", "result": 0},
            {"jsonrpc": "2.0", "result": None, "error": {}},
            {"jsonrpc": "2.0", "method": "read", "result": None},
            {
                "jsonrpc": "2.0",
                "method": "read",
                "error": {"code": 1, "message": "bad"},
            },
            {"jsonrpc": "2.0", "error": {"code": True, "message": "bad"}},
            {"jsonrpc": "2.0", "error": {"code": -32602}},
            {"jsonrpc": "2.0", "error": None},
        ]
        for request_id, body in enumerate(bodies, start=1):
            with self.subTest(body=body):
                await ports.outgoing.put(Request(1, request_id, "read"))
                await socket.incoming.put(json.dumps({"id": request_id, **body}))
                failure = await receive(ports.incoming)
                assert isinstance(failure, InvalidResponse)
                self.assertEqual(
                    (failure.connection_id, failure.request_id), (1, request_id)
                )
                self.assertTrue(failure.reason)

    async def test_bad_frames_and_encoding_error_leave_connection_usable(self) -> None:
        socket = FakeWaveLinkSocket()
        ports = (await self.connected(socket)).ports
        with self.assertLogs("wavelink_adapter.transport", "WARNING"):
            for raw in (
                "{",
                "[]",
                '{"jsonrpc":"2.0","id":true,"result":0}',
                '{"jsonrpc":"2.0","id":-1,"result":0}',
                '{"jsonrpc":"2.0","id":0,"result":0}',
                '{"jsonrpc":"2.0","id":0}',
                '{"jsonrpc":"2.0","id":1,"method":"serverRequest"}',
                '{"jsonrpc":"2.0","id":1,"result":1e999}',
            ):
                await socket.incoming.put(raw)
            await ports.outgoing.put(Request(1, 1, "invalid", {"level": float("nan")}))
            failure = await receive(ports.incoming)
            assert isinstance(failure, SendFailed)
            self.assertEqual(failure.request_id, 1)
            await ports.outgoing.put(Request(1, 2, "valid"))
            self.assertEqual(
                await receive(ports.incoming), Response(1, 2, {"method": "valid"})
            )
        self.assertEqual(
            [msg["method"] for msg in socket.sent], ["getApplicationInfo", "valid"]
        )

    async def test_send_failure_waits_for_incoming_then_reports_disconnect(
        self,
    ) -> None:
        socket = FakeWaveLinkSocket(failing_methods={"badWrite"})
        ports = (await self.connected(socket)).ports
        await ports.outgoing.put(Request(1, 1, "first"))
        await ports.outgoing.put(Request(1, 2, "badWrite"))
        async with asyncio.timeout(2):
            while not socket.closed:
                await asyncio.sleep(0)
        self.assertEqual(
            await receive(ports.incoming), Response(1, 1, {"method": "first"})
        )
        event = await receive(ports.session_events)
        assert isinstance(event, Disconnected)
        self.assertIn("socket write failed", event.reason)
        self.assertEqual(event.incoming_count, 2)
        self.assertEqual(await receive(ports.incoming), SendFailed(1, 2, event.reason))

    async def test_outgoing_freezes_nested_params_at_enqueue(self) -> None:
        socket = PausedSocket()
        ports = (await self.connected(socket)).ports
        await ports.outgoing.put(Request(1, 1, "blocked"))
        await asyncio.wait_for(socket.started.wait(), 2)
        mix: dict[str, JsonValue] = {"id": "monitor", "level": 0.1}
        mixes: list[JsonValue] = [mix]
        params: dict[str, JsonValue] = {"id": "mic", "mixes": mixes}
        await ports.outgoing.put(Request(1, 2, "setChannel", params))
        params["id"] = "other"
        mix["level"] = 0.9
        mixes.append({"id": "stream"})
        socket.resume.set()
        await receive(ports.incoming)
        await receive(ports.incoming)
        self.assertEqual(
            socket.sent[-1]["params"],
            {"id": "mic", "mixes": [{"id": "monitor", "level": 0.1}]},
        )

    async def test_outgoing_timeout_and_cancellation_before_send(self) -> None:
        socket = PausedSocket()
        ports = (await self.connected(socket, size=2)).ports
        await ports.outgoing.put(Request(1, 1, "blocked"))
        await asyncio.wait_for(socket.started.wait(), 2)
        cancelled = Request(1, 2, "cancelled")
        await ports.outgoing.put(cancelled)
        cancelled.cancelled.set()
        deadline = asyncio.get_running_loop().time() + 0.02
        await ports.outgoing.put(Request(1, 3, "expired", deadline=deadline))
        with self.assertRaises(TimeoutError):
            await ports.outgoing.put(Request(1, 4, "queueFull", deadline=deadline))
        waiting = asyncio.create_task(ports.outgoing.put(Request(1, 5, "waiting")))
        await asyncio.sleep(0)
        self.assertFalse(waiting.done())
        waiting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiting
        socket.resume.set()
        await asyncio.wait_for(ports.outgoing.put(Request(1, 6, "last")), 2)
        self.assertEqual(
            await receive(ports.incoming), Response(1, 1, {"method": "blocked"})
        )
        self.assertEqual(
            await receive(ports.incoming), Response(1, 6, {"method": "last"})
        )
        self.assertEqual([msg["id"] for msg in socket.sent], [0, 1, 6])

    async def test_reconnect_rediscovers_and_never_replays_commands(self) -> None:
        first = PausedSocket()
        first.ignored_methods.add("setChannel")
        second = FakeWaveLinkSocket()
        addresses = Mock(side_effect=[[ADDRESS], [ADDRESS], [OTHER]])
        transport = Transport(
            addresses, WAVE_LINK_PROBE, queue_size=1, reconnect_initial_delay=0.01
        )
        ports = self.start(transport, first, OSError("restarting"), second)
        self.assertIsInstance(await receive(ports.session_events), Connected)
        await ports.outgoing.put(Request(1, 1, "setChannel"))
        await ports.outgoing.put(Request(1, 2, "blocked"))
        await asyncio.wait_for(first.started.wait(), 2)
        await ports.outgoing.put(Request(1, 3, "queued"))
        waiting = asyncio.create_task(ports.outgoing.put(Request(1, 4, "waiting")))
        await asyncio.sleep(0)
        self.assertFalse(waiting.done())
        await first.remote_close()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(waiting, 2)
        first.resume.set()
        event = await receive(ports.session_events)
        assert isinstance(event, Disconnected)
        self.assertEqual((event.connection_id, event.incoming_count), (1, 0))
        self.assertIsInstance(await receive(ports.session_events), ConnectionFailed)
        self.assertEqual(
            await receive(ports.session_events),
            Connected(2, OTHER, {"appID": "EWL", "interfaceRevision": 1}),
        )
        self.assertIs(ports, transport.ports)
        with self.assertRaises(ConnectionError):
            await ports.outgoing.put(Request(1, 5, "stale"))
        await ports.outgoing.put(Request(2, 1, "new"))
        self.assertEqual(
            await receive(ports.incoming), Response(2, 1, {"method": "new"})
        )
        self.assertEqual(
            [msg["method"] for msg in second.sent], ["getApplicationInfo", "new"]
        )
        self.assertEqual(addresses.call_count, 3)

    async def test_session_events_keep_order_under_backpressure(self) -> None:
        first = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        second = FakeWaveLinkSocket()
        transport = Transport(
            lambda: [ADDRESS],
            WAVE_LINK_PROBE,
            queue_size=1,
            reconnect_initial_delay=0.01,
        )
        ports = self.start(transport, first, second)
        await first.respond_error(0, -32601, "Method not found", None)
        # Leave ConnectionFailed in the only slot until the next probe succeeds.
        async with asyncio.timeout(2):
            while not second.sent:
                await asyncio.sleep(0.001)
        failure = await receive(ports.session_events)
        assert isinstance(failure, ConnectionFailed)
        self.assertIn("-32601", failure.reason)
        self.assertIsInstance(await receive(ports.session_events), Connected)
        self.assertTrue(first.closed)
        await transport.stop()
        self.assertTrue(second.closed)

    async def test_send_timeout_closes_session(self) -> None:
        socket = PausedSocket()
        transport = Transport(
            lambda: [ADDRESS], WAVE_LINK_PROBE, auto_reconnect=False, send_timeout=0.02
        )
        ports = self.start(transport, socket)
        await receive(ports.session_events)
        await ports.outgoing.put(Request(1, 1, "blocked"))
        self.assertEqual(
            await receive(ports.incoming), SendFailed(1, 1, "TimeoutError")
        )
        self.assertEqual(
            await receive(ports.session_events), Disconnected(1, "TimeoutError", 1)
        )
        self.assertTrue(socket.closed)

    async def test_stop_aborts_when_closing_a_blocked_write_times_out(self) -> None:
        socket = PausedSocket()
        transport = Transport(lambda: [ADDRESS], WAVE_LINK_PROBE, close_timeout=0.02)
        ports = self.start(transport, socket)
        await receive(ports.session_events)
        await ports.outgoing.put(Request(1, 1, "blocked"))
        await asyncio.wait_for(socket.started.wait(), 2)
        with pause_close(socket):
            await asyncio.wait_for(transport.stop(), 2)
        socket.transport.abort.assert_called_once_with()
        self.assertTrue(socket.closed)

    async def test_send_timeout_and_blocked_close_allow_reconnection(self) -> None:
        socket = PausedSocket()
        transport = Transport(
            lambda: [ADDRESS],
            WAVE_LINK_PROBE,
            send_timeout=0.02,
            close_timeout=0.02,
            reconnect_initial_delay=0.01,
        )
        ports = self.start(transport, socket, FakeWaveLinkSocket())
        await receive(ports.session_events)
        with pause_close(socket):
            await ports.outgoing.put(Request(1, 1, "blocked"))
            self.assertEqual(
                await receive(ports.incoming), SendFailed(1, 1, "TimeoutError")
            )
            self.assertEqual(
                await receive(ports.session_events), Disconnected(1, "TimeoutError", 1)
            )
            socket.transport.abort.assert_called_once_with()
            self.assertIsInstance(await receive(ports.session_events), Connected)

    async def test_cancelling_stop_twice_joins_send_and_close_tasks(self) -> None:
        before = asyncio.all_tasks()
        socket = PausedSocket()
        transport = Transport(lambda: [ADDRESS], WAVE_LINK_PROBE, close_timeout=0.1)
        ports = self.start(transport, socket)
        await receive(ports.session_events)
        await ports.outgoing.put(Request(1, 1, "blocked"))
        await asyncio.wait_for(socket.started.wait(), 2)
        with pause_close(socket) as (closing, _):
            stop = asyncio.create_task(transport.stop())
            await asyncio.wait_for(closing.wait(), 2)
            for _ in range(2):
                stop.cancel()
                await asyncio.sleep(0)
                self.assertFalse(stop.done())
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(stop, 2)
        socket.transport.abort.assert_called_once_with()
        self.assertFalse(asyncio.all_tasks() - before)

    async def test_stop_during_probe_and_retry_sleep(self) -> None:
        socket = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        discovery = Mock(return_value=[ADDRESS])
        transport = Transport(discovery, WAVE_LINK_PROBE)
        ports = self.start(transport, socket)
        transport.start()
        async with asyncio.timeout(2):
            while not socket.sent:
                await asyncio.sleep(0.001)
        await asyncio.wait_for(transport.stop(), 2)
        self.assertTrue(socket.closed)
        with self.assertRaises(TransportStopped):
            await receive(ports.session_events)
        discovery.assert_called_once()

        retry = Transport(discovery, WAVE_LINK_PROBE, reconnect_initial_delay=10)
        retry_ports = self.start(retry, OSError("offline"))
        self.assertIsInstance(
            await receive(retry_ports.session_events), ConnectionFailed
        )
        await asyncio.wait_for(retry.stop(), 2)
        self.assertEqual(discovery.call_count, 2)

    async def test_immediate_stop_is_terminal_even_before_first_task_step(self) -> None:
        discovery = Mock(return_value=[ADDRESS])
        transport = Transport(discovery, WAVE_LINK_PROBE)
        transport.start()
        await transport.stop()
        with self.assertRaises(TransportStopped):
            await receive(transport.ports.session_events)
        discovery.assert_not_called()

    async def test_request_stop_rejects_work_before_socket_finishes_closing(
        self,
    ) -> None:
        socket = FakeWaveLinkSocket()
        transport = await self.connected(socket)
        with pause_close(socket) as (closing, release):
            transport.request_stop()
            with self.assertRaises(TransportStopped):
                transport.start()
            with self.assertRaises(TransportStopped):
                await transport.ports.outgoing.put(Request(1, 1, "late"))
            await asyncio.wait_for(closing.wait(), timeout=1)
            self.assertFalse(socket.closed)
            release.set()
            await transport.stop()
        self.assertTrue(socket.closed)

    async def test_stop_finishes_closing_rejected_socket(self) -> None:
        socket = FakeWaveLinkSocket(ignored_methods={"getApplicationInfo"})
        with pause_close(socket) as (closing, release):
            transport = Transport(lambda: [ADDRESS, OTHER], WAVE_LINK_PROBE)
            self.start(transport, socket)
            await socket.respond(0, {"appID": "other"})
            await asyncio.wait_for(closing.wait(), 2)
            asyncio.get_running_loop().call_soon(release.set)
            await transport.stop()
        self.assertTrue(socket.closed)

    async def test_stop_wakes_all_waiters_and_closes_socket(self) -> None:
        socket = PausedSocket()
        transport = await self.connected(socket)
        ports = transport.ports
        await ports.outgoing.put(Request(1, 1, "blocked"))
        await asyncio.wait_for(socket.started.wait(), 2)
        await ports.outgoing.put(Request(1, 2, "queued"))
        waiters = [
            asyncio.create_task(ports.outgoing.put(Request(1, 3, "waiting"))),
            asyncio.create_task(ports.incoming.get()),
            asyncio.create_task(ports.notifications.get()),
            asyncio.create_task(ports.session_events.get()),
        ]
        await asyncio.sleep(0)
        self.assertFalse(any(task.done() for task in waiters))
        await asyncio.wait_for(transport.stop(), 2)
        for task in waiters:
            with self.assertRaises(TransportStopped):
                await asyncio.wait_for(task, 2)
        self.assertTrue(socket.closed)
        with self.assertRaises(TransportStopped):
            transport.start()

    async def fill_incoming(self, socket: FakeWaveLinkSocket) -> Transport:
        """Leave one reply in the queue and another waiting for space."""
        socket.ignored_methods.add("read")
        transport = await self.connected(socket)
        ports = transport.ports
        async with asyncio.timeout(2):
            await ports.outgoing.put(Request(1, 1, "read"))
            await ports.outgoing.put(Request(1, 2, "read"))
            while len(socket.sent) < 3:
                await asyncio.sleep(0)
            await socket.respond(1, "first")
            await socket.respond(2, "second")
            while not socket.incoming.empty():
                await asyncio.sleep(0)
        return transport

    async def test_stop_preserves_reply_waiting_for_space_in_incoming(self) -> None:
        transport = await self.fill_incoming(FakeWaveLinkSocket())
        ports = transport.ports
        await asyncio.wait_for(transport.stop(), 2)
        self.assertEqual(await receive(ports.incoming), Response(1, 1, "first"))
        self.assertEqual(await receive(ports.incoming), Response(1, 2, "second"))
        with self.assertRaises(TransportStopped):
            await receive(ports.incoming)

    async def test_stop_while_writer_is_waiting_on_full_incoming(self) -> None:
        socket = FakeWaveLinkSocket()
        transport = await self.connected(socket)
        ports = transport.ports
        await ports.outgoing.put(Request(1, 1, "first"))
        await ports.outgoing.put(Request(1, 2, "invalid", float("nan")))
        await asyncio.sleep(0)
        await asyncio.wait_for(transport.stop(), 2)
        self.assertTrue(socket.closed)
        self.assertEqual(
            await receive(ports.incoming), Response(1, 1, {"method": "first"})
        )
        failure = await receive(ports.incoming)
        assert isinstance(failure, SendFailed)
        self.assertEqual(failure.request_id, 2)
        with self.assertRaises(TransportStopped):
            await receive(ports.incoming)

    async def test_stop_keeps_reply_and_send_failure_during_socket_close(self) -> None:
        socket = FakeWaveLinkSocket(failing_methods={"badWrite"})
        transport = await self.fill_incoming(socket)
        ports = transport.ports
        with pause_close(socket) as (closing, release):
            await ports.outgoing.put(Request(1, 3, "badWrite"))
            await asyncio.wait_for(closing.wait(), 2)
            asyncio.get_running_loop().call_soon(release.set)
            await asyncio.wait_for(transport.stop(), 2)
        self.assertEqual(await receive(ports.incoming), Response(1, 1, "first"))
        self.assertEqual(await receive(ports.incoming), Response(1, 2, "second"))
        failure = await receive(ports.incoming)
        assert isinstance(failure, SendFailed)
        self.assertEqual(failure.request_id, 3)
        with self.assertRaises(TransportStopped):
            await receive(ports.incoming)
