from __future__ import annotations

import asyncio
import json
import unittest
from typing import TypeVar
from unittest.mock import AsyncMock, patch

import websockets
from websockets.asyncio.server import ServerConnection

from tests.test_transport import ADDRESS, PausedSocket
from wavelink_adapter import WaveLinkAdapter
from wavelink_adapter.api import RestorationResult, WaveLinkAPI
from wavelink_adapter.messaging import (
    Connected,
    ConnectionFailed,
    Disconnected,
    InvalidResponseError,
    JsonValue,
    Messaging,
    MessagingPort,
    MessagingStopped,
    Notification,
    RpcError,
    SendError,
    SessionEvent,
)
from wavelink_adapter.transport import (
    Incoming,
    InvalidResponse,
    Probe,
    Request,
    Response,
    SendFailed,
    Transport,
    TransportPorts,
    TransportStopped,
)
from wavelink_adapter.wave_link import WAVE_LINK_PROBE

T = TypeVar("T")


class Inbox(asyncio.Queue[T | None]):
    async def get(self) -> T:
        message = await super().get()
        if message is None:
            raise TransportStopped
        return message


class Outgoing:
    """Expose the submitted request even when admission is blocked."""

    def __init__(self) -> None:
        self.requests: asyncio.Queue[Request] = asyncio.Queue()
        self.ready = asyncio.Event()
        self.ready.set()
        self.waiting = 0

    async def put(self, request: Request) -> None:
        self.requests.put_nowait(request)
        self.waiting += 1
        try:
            await self.ready.wait()
        finally:
            self.waiting -= 1


class MessagingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.outgoing = Outgoing()
        self.incoming: Inbox[Incoming] = Inbox()
        self.notifications: asyncio.Queue[Notification] = asyncio.Queue(maxsize=1)
        self.sessions: Inbox[SessionEvent] = Inbox()
        self.ports = TransportPorts(
            self.outgoing, self.incoming, self.notifications, self.sessions
        )
        self.messaging = Messaging(self.ports, rpc_timeout=None)
        self.addAsyncCleanup(self.messaging.stop)

    async def connect(self, connection_id: int = 1) -> None:
        self.messaging.start()
        event = Connected(connection_id, "local", {"service": "ready"})
        await self.sessions.put(event)
        self.assertEqual(await self.messaging.next_session_event(), event)

    async def submit(
        self, method: str, params: JsonValue = None, *, timeout: float | None = None
    ) -> tuple[asyncio.Task[JsonValue], Request]:
        call = asyncio.create_task(self.messaging.call(method, params, timeout=timeout))
        return call, await self.outgoing.requests.get()

    async def test_protocol_port_exposes_only_calls_and_event_reads(self) -> None:
        port: MessagingPort = self.messaging.port
        self.assertEqual(
            {name for name in dir(port) if not name.startswith("_")},
            {"call", "next_notification", "next_session_event"},
        )
        async with asyncio.timeout(2):
            self.messaging.start()
            connected = Connected(1, "local", None)
            await self.sessions.put(connected)
            self.assertEqual(await port.next_session_event(), connected)
            call = asyncio.create_task(
                port.call("setChannel", {"id": "mic"}, timeout=1)
            )
            request = await self.outgoing.requests.get()
            self.assertEqual(
                (request.method, request.params), ("setChannel", {"id": "mic"})
            )
            self.assertIsNotNone(request.deadline)
            await self.incoming.put(Response(1, request.request_id, True))
            self.assertIs(await call, True)
            notification = Notification(1, "channelChanged", {"id": "mic"})
            await self.notifications.put(notification)
            self.assertEqual(await port.next_notification(), notification)
            await self.messaging.stop()
            with self.assertRaises(MessagingStopped):
                await port.call("getChannels")

    async def test_parallel_calls_return_raw_results_in_reverse_order(self) -> None:
        async with asyncio.timeout(2):
            await self.connect(7)
            first, read = await self.submit("getChannels")
            second, write = await self.submit("setChannel", {"id": "mic"})
            third, custom = await self.submit("unknown", [False, 1])
            self.assertEqual(read, Request(7, 1, "getChannels"))
            self.assertEqual(write, Request(7, 2, "setChannel", {"id": "mic"}))
            self.assertEqual(custom, Request(7, 3, "unknown", [False, 1]))
            await self.incoming.put(Response(7, 3, None))
            await self.incoming.put(Response(7, 2, False))
            self.assertIsNone(await third)
            self.assertIs(await second, False)
            self.assertFalse(first.done())
            await self.incoming.put(Response(7, 1, {"channels": []}))
            self.assertEqual(await first, {"channels": []})

    async def test_request_errors_keep_context_and_do_not_end_session(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            error: dict[str, JsonValue] = {
                "code": -32602,
                "message": "bad params",
                "data": {"field": "id"},
            }
            rpc, _ = await self.submit("setChannel")
            malformed, _ = await self.submit("read")
            failed, _ = await self.submit("write")
            await self.incoming.put(Response(1, 1, error=error))
            await self.incoming.put(InvalidResponse(1, 2, "missing result"))
            await self.incoming.put(SendFailed(1, 3, "encoding failed"))
            with self.assertRaises(RpcError) as caught:
                await rpc
            exc = caught.exception
            self.assertEqual(
                (exc.connection_id, exc.request_id, exc.method), (1, 1, "setChannel")
            )
            self.assertEqual(
                (exc.code, exc.message, exc.data),
                (-32602, "bad params", {"field": "id"}),
            )
            self.assertEqual(exc.error, error)
            with self.assertRaisesRegex(
                InvalidResponseError, "missing result"
            ) as invalid:
                await malformed
            self.assertEqual(invalid.exception.method, "read")
            with self.assertRaisesRegex(SendError, "encoding failed") as send:
                await failed
            self.assertEqual(send.exception.request_id, 3)
            last, _ = await self.submit("read")
            await self.incoming.put(Response(1, 4, "ok"))
            self.assertEqual(await last, "ok")

    async def test_disconnect_read_first_waits_for_all_accepted_messages(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            read, _ = await self.submit("read")
            write, _ = await self.submit("write")
            malformed, _ = await self.submit("invalid")
            unanswered, _ = await self.submit("setChannel")
            disconnect = Disconnected(1, "lost", 5)
            await self.sessions.put(disconnect)
            while not self.sessions.empty():
                await asyncio.sleep(0)
            with self.assertRaises(ConnectionError):
                await self.messaging.call("tooLate")
            await self.incoming.put(Response(1, 99, "unknown"))
            await self.incoming.put(SendFailed(1, 2, "write failed"))
            await self.incoming.put(InvalidResponse(1, 3, "malformed"))
            await self.incoming.put(Response(1, 2, "duplicate"))
            with self.assertRaisesRegex(SendError, "write failed"):
                await write
            with self.assertRaises(InvalidResponseError):
                await malformed
            self.assertFalse(unanswered.done())
            await self.incoming.put(Response(1, 1, "received"))
            self.assertEqual(await read, "received")
            with self.assertRaisesRegex(ConnectionError, "lost"):
                await unanswered
            self.assertEqual(await self.messaging.next_session_event(), disconnect)

    async def test_reply_first_and_reconnect_never_replay_or_mix_calls(self) -> None:
        async with asyncio.timeout(2):
            port = self.messaging.port
            await self.connect()
            read, _ = await self.submit("getChannels")
            write, _ = await self.submit("setChannel")
            await self.incoming.put(Response(1, 1, "first"))
            self.assertEqual(await read, "first")
            disconnect = Disconnected(1, "lost", 1)
            failed = ConnectionFailed("offline")
            await self.sessions.put(disconnect)
            await self.sessions.put(failed)
            self.assertEqual(await port.next_session_event(), disconnect)
            self.assertEqual(await port.next_session_event(), failed)
            with self.assertRaisesRegex(ConnectionError, "lost"):
                await write
            await self.connect(2)
            self.assertIs(port, self.messaging.port)
            new, request = await self.submit("unknown")
            self.assertEqual(request, Request(2, 1, "unknown"))
            await self.incoming.put(Response(1, 1, "stale"))
            await self.incoming.put(Response(2, 1, "second"))
            self.assertEqual(await new, "second")
            self.assertTrue(self.outgoing.requests.empty())

    async def test_rejects_stale_calls_before_allocating_an_id(self) -> None:
        async with asyncio.timeout(2):
            port = self.messaging.port
            await self.connect(7)
            lost = Disconnected(7, "lost", 0)
            connected = Connected(8, "local", None)
            await self.sessions.put(lost)
            await self.sessions.put(connected)
            while not self.sessions.empty():
                await asyncio.sleep(0)

            with self.assertRaises(ConnectionError):
                await port.call("restore")
            self.assertEqual(await port.next_session_event(), lost)
            with self.assertRaises(ConnectionError):
                await port.call("restore")
            self.assertEqual(await port.next_session_event(), connected)
            with self.assertRaisesRegex(ConnectionError, "7.*8"):
                await port.call("restore", expected_connection_id=7)
            self.assertTrue(self.outgoing.requests.empty())

            task = asyncio.create_task(port.call("restore", expected_connection_id=8))
            self.assertEqual(
                await self.outgoing.requests.get(), Request(8, 1, "restore")
            )
            await self.incoming.put(Response(8, 1, True))
            self.assertIs(await task, True)

    async def test_expected_connection_id_must_be_a_positive_integer(self) -> None:
        await self.connect()
        for value in (0, -1, True):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "expected_connection_id"),
            ):
                await self.messaging.call("bad", expected_connection_id=value)
        self.assertTrue(self.outgoing.requests.empty())

    async def test_timeout_and_cancel_during_admission_and_after_enqueue(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            for blocked in (True, False):
                if blocked:
                    self.outgoing.ready.clear()
                else:
                    self.outgoing.ready.set()
                start = asyncio.get_running_loop().time()
                expired, request = await self.submit("slow", timeout=0.02)
                assert request.deadline is not None
                self.assertGreaterEqual(request.deadline, start + 0.02)
                with self.assertRaisesRegex(TimeoutError, "slow"):
                    await expired
                self.assertTrue(request.cancelled.is_set())
                cancelled, other = await self.submit("cancel")
                cancelled.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await cancelled
                self.assertTrue(other.cancelled.is_set())
                self.assertEqual(self.outgoing.waiting, 0)
                await self.incoming.put(Response(1, request.request_id, "late"))
                await self.incoming.put(Response(1, other.request_id, "late"))
            last, _ = await self.submit("last")
            await self.incoming.put(Response(1, 5, "ok"))
            self.assertEqual(await last, "ok")
            disconnect = Disconnected(1, "done", 5)
            await self.sessions.put(disconnect)
            self.assertEqual(await self.messaging.next_session_event(), disconnect)

    async def test_cancel_before_writer_resumes_prevents_send(self) -> None:
        resume = asyncio.Event()
        queued = asyncio.Event()
        sent: list[str] = []

        async def writer() -> None:
            request = await self.outgoing.requests.get()
            queued.set()
            await resume.wait()
            if not request.cancelled.is_set():
                sent.append(request.method)

        async with asyncio.timeout(2):
            await self.connect()
            sending = asyncio.create_task(writer())
            call = asyncio.create_task(self.messaging.call("setChannel"))
            await queued.wait()
            call.cancel()
            resume.set()
            with self.assertRaises(asyncio.CancelledError):
                await call
            await sending
            self.assertEqual(sent, [])

    async def test_failed_admission_does_not_wait_for_a_reply(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            with (
                patch.object(
                    self.outgoing, "put", side_effect=ConnectionError("inactive")
                ),
                self.assertRaisesRegex(ConnectionError, "inactive"),
            ):
                await self.messaging.call("old")
            with (
                patch.object(self.outgoing, "put", side_effect=TransportStopped),
                self.assertRaises(MessagingStopped),
            ):
                await self.messaging.call("closed")

    async def test_default_timeout_and_per_call_override(self) -> None:
        async with asyncio.timeout(2):
            self.messaging = Messaging(self.ports, rpc_timeout=0.02)
            self.addAsyncCleanup(self.messaging.stop)
            await self.connect()
            expired, _ = await self.submit("slow")
            with self.assertRaisesRegex(TimeoutError, "slow"):
                await expired
            start = asyncio.get_running_loop().time()
            read, request = await self.submit("read", timeout=10)
            assert request.deadline is not None
            self.assertGreaterEqual(request.deadline, start + 10)
            await self.incoming.put(Response(1, request.request_id, "ok"))
            self.assertEqual(await read, "ok")

    async def test_full_notifications_do_not_block_replies_or_disconnect(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            notification = Notification(1, "customEvent", [True, {"raw": None}])
            await self.notifications.put(notification)
            call, _ = await self.submit("read")
            await self.incoming.put(Response(1, 1, 42))
            disconnect = Disconnected(1, "lost", 1)
            await self.sessions.put(disconnect)
            self.assertEqual(await call, 42)
            self.assertEqual(await self.messaging.next_session_event(), disconnect)
            self.assertEqual(await self.messaging.next_notification(), notification)

    async def test_cancelled_session_reader_does_not_consume_a_transition(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            reader = asyncio.create_task(self.messaging.next_session_event())
            await asyncio.sleep(0)
            disconnect = Disconnected(1, "lost", 0)
            await self.sessions.put(disconnect)
            while not self.sessions.empty():
                await asyncio.sleep(0)
            reader.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await reader
            self.assertEqual(await self.messaging.next_session_event(), disconnect)

    async def test_cancelled_notification_reader_leaves_message_for_next_read(
        self,
    ) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            reader = asyncio.create_task(self.messaging.next_notification())
            await asyncio.sleep(0)
            notification = Notification(1, "custom", None)
            await self.notifications.put(notification)
            reader.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await reader
            self.assertEqual(await self.messaging.next_notification(), notification)

    async def test_reader_cancellation_takes_precedence_over_messaging_stop(
        self,
    ) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            reader = asyncio.create_task(self.messaging.next_notification())
            await asyncio.sleep(0)
            stop = asyncio.create_task(self.messaging.stop())
            await asyncio.sleep(0)
            reader.cancel()
            await stop
            with self.assertRaises(asyncio.CancelledError):
                await reader

    async def test_transport_stop_without_disconnect_drains_incoming(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            read, _ = await self.submit("read")
            write, _ = await self.submit("write")
            await self.sessions.put(None)
            while not self.sessions.empty():
                await asyncio.sleep(0)
            await self.incoming.put(Response(1, 1, "last"))
            await self.incoming.put(None)
            self.assertEqual(await read, "last")
            with self.assertRaises(MessagingStopped):
                await write
            with self.assertRaises(MessagingStopped):
                await self.messaging.next_session_event()

    async def test_stop_interrupts_all_waiters_without_closing_ports(self) -> None:
        async with asyncio.timeout(2):
            await self.connect()
            first, queued = await self.submit("queued")
            self.outgoing.ready.clear()
            second, blocked = await self.submit("blocked")
            session = asyncio.create_task(self.messaging.next_session_event())
            notification = asyncio.create_task(self.messaging.next_notification())
            await asyncio.sleep(0)
            await self.messaging.stop()
            for task in (first, second, session, notification):
                with self.assertRaises(MessagingStopped):
                    await task
            self.assertTrue(queued.cancelled.is_set())
            self.assertTrue(blocked.cancelled.is_set())
            self.assertEqual(self.outgoing.waiting, 0)
            event = Notification(1, "unread", None)
            await self.notifications.put(event)
            self.assertEqual(await self.notifications.get(), event)
            with self.assertRaises(MessagingStopped):
                self.messaging.start()
            with self.assertRaises(MessagingStopped):
                await self.messaging.call("tooLate")

    async def test_invalid_inputs_and_calls_without_a_connection(self) -> None:
        for value in (0, -1, float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                Messaging(self.ports, rpc_timeout=value)
            with self.assertRaises(ValueError):
                await self.messaging.call("bad", timeout=value)
        with self.assertRaises(ValueError):
            await self.messaging.call("")
        with self.assertRaises(ConnectionError):
            await self.messaging.call("beforeStart")
        self.messaging.start()
        with self.assertRaises(ConnectionError):
            await self.messaging.call("beforeConnect")
        self.assertTrue(self.outgoing.requests.empty())
        await self.messaging.stop()
        with self.assertRaises(MessagingStopped):
            await self.messaging.next_session_event()


class MessagingTransportTests(unittest.IsolatedAsyncioTestCase):
    async def checkpoint(self, api: WaveLinkAPI, socket: PausedSocket) -> None:
        # Let the calls reach the outbox while the socket writer is paused.
        reached = asyncio.Event()
        api.on("checkpoint", lambda _: reached.set())
        await socket.notify("checkpoint", None)
        await reached.wait()

    async def test_cancel_queued_command_in_both_writer_wakeup_orders(self) -> None:
        for cancel_first in (True, False):
            socket = PausedSocket()
            with (
                self.subTest(cancel_first=cancel_first),
                patch("websockets.connect", AsyncMock(return_value=socket)),
            ):
                async with (
                    asyncio.timeout(2),
                    WaveLinkAdapter(addresses=lambda: [ADDRESS], queue_size=1) as api,
                ):
                    await api.wait_until_ready()
                    blocked = asyncio.create_task(api.call("blocked"))
                    await socket.started.wait()
                    mute = asyncio.create_task(api.set_channel_mute("mic", True))
                    await self.checkpoint(api, socket)
                    if cancel_first:
                        mute.cancel()
                        socket.resume.set()
                    else:
                        socket.resume.set()
                        mute.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await mute
                    await blocked
                    self.assertEqual([msg["id"] for msg in socket.sent], [0, 1])

    async def test_full_outbox_keeps_subscription_order_across_reconnect(self) -> None:
        class SubscriptionSocket(PausedSocket):
            async def send(self, raw: str) -> None:
                request = json.loads(raw)
                if request["method"] == "setSubscription":
                    self.sent.append(request)
                    await self.respond(request["id"], request["params"])
                else:
                    await super().send(raw)

        first, second = SubscriptionSocket(), SubscriptionSocket()
        adapter = WaveLinkAdapter(
            addresses=lambda: [ADDRESS], queue_size=1, reconnect_initial_delay=0.01
        )
        with patch("websockets.connect", AsyncMock(side_effect=[first, second])):
            async with asyncio.timeout(2), adapter as api:
                await api.wait_until_ready()
                blocked = asyncio.create_task(api.call("blocked"))
                await first.started.wait()
                queued = asyncio.create_task(api.call("queued"))
                disable = asyncio.create_task(api.subscribe_focused_app(False))
                await self.checkpoint(api, first)
                # The last submit and the older waiter compete for the freed slot.
                enable = asyncio.create_task(api.subscribe_focused_app())
                await asyncio.sleep(0)
                first.resume.set()
                await asyncio.gather(blocked, queued, disable, enable)
                self.assertEqual([msg["id"] for msg in first.sent], [0, 1, 2, 3, 4])
                await first.remote_close()
                while api.session.connection_id != 2:
                    await asyncio.sleep(0)
                ready = await api.wait_until_ready()
                self.assertEqual(
                    ready.restoration, (RestorationResult("focusedAppChanged"),)
                )
                self.assertEqual(second.sent[1]["params"], first.sent[4]["params"])

    async def test_admission_waiters_can_expire_or_cancel_independently(self) -> None:
        socket = PausedSocket()
        transport = Transport(lambda: [ADDRESS], WAVE_LINK_PROBE, queue_size=1)
        self.addAsyncCleanup(transport.stop)
        with patch("websockets.connect", AsyncMock(return_value=socket)):
            async with asyncio.timeout(2):
                transport.start()
                ports = transport.ports
                await ports.session_events.get()
                put = ports.outgoing.put
                await put(Request(1, 1, "blocked"))
                await socket.started.wait()
                await put(Request(1, 2, "queued"))
                first = asyncio.create_task(put(Request(1, 3, "waiting")))
                await asyncio.sleep(0)
                # Invalid connections must still be rejected before admission.
                with self.assertRaises(ConnectionError):
                    await put(Request(2, 1, "inactive"))
                deadline = asyncio.get_running_loop().time() + 0.02
                with self.assertRaises(TimeoutError):
                    await put(Request(1, 4, "expired", deadline=deadline))
                last = asyncio.create_task(put(Request(1, 5, "last")))
                await asyncio.sleep(0)
                first.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await first
                socket.resume.set()
                await last
                replies = [await ports.incoming.get() for _ in range(3)]
                self.assertEqual([r.request_id for r in replies], [1, 2, 5])
                self.assertEqual([msg["id"] for msg in socket.sent], [0, 1, 2, 5])

    async def test_transport_closure_preserves_replies_and_unread_events(self) -> None:
        async def handler(socket: ServerConnection) -> None:
            await socket.recv()
            await socket.send('{"jsonrpc":"2.0","id":0,"result":true}')
            read = json.loads(await socket.recv())
            await socket.recv()
            await socket.send('{"jsonrpc":"2.0","method":"unknown","params":[1]}')
            await socket.send(
                json.dumps({"jsonrpc": "2.0", "id": read["id"], "result": 42})
            )

        async with (
            asyncio.timeout(3),
            websockets.serve(handler, "127.0.0.1", 0) as server,
        ):
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            transport = Transport(
                lambda: [address], Probe("check", lambda _: None), auto_reconnect=False
            )
            messaging = Messaging(transport.ports)
            self.addAsyncCleanup(transport.stop)
            self.addAsyncCleanup(messaging.stop)
            messaging.start()
            transport.start()
            self.assertEqual(
                await messaging.next_session_event(), Connected(1, address, True)
            )
            read, write = await asyncio.gather(
                messaging.call("read"), messaging.call("write"), return_exceptions=True
            )
            self.assertEqual(read, 42)
            self.assertIsInstance(write, ConnectionError)
            self.assertIsInstance(await messaging.next_session_event(), Disconnected)
            with self.assertRaises(MessagingStopped):
                await messaging.next_session_event()
            self.assertEqual(
                await messaging.next_notification(), Notification(1, "unknown", [1])
            )
            with self.assertRaises(MessagingStopped):
                await messaging.next_notification()
