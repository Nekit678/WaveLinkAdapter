from __future__ import annotations

import asyncio
import json
import unittest
import urllib.error
import urllib.request
from typing import Any
from unittest.mock import patch

import websockets
from websockets.asyncio.server import ServerConnection
from websockets.typing import Origin

from examples.web_mixer.server import WaveLinkWebSocketServer
from wavelink_adapter import WaveLinkAdapter


class OfflineServerTests(unittest.IsolatedAsyncioTestCase):
    async def test_close_cancellation_joins_blocked_client_and_stops_adapter(
        self,
    ) -> None:
        server = WaveLinkWebSocketServer(
            WaveLinkAdapter(addresses=list), port=0, max_concurrent_requests=1
        )
        self.addAsyncCleanup(server.close)
        await server.start()
        started = asyncio.Event()
        cleaning = asyncio.Event()
        release = asyncio.Event()

        async def hold(method: str, params: Any) -> None:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()

        async with (
            asyncio.timeout(3),
            websockets.connect(f"ws://127.0.0.1:{server.bound_port}") as socket,
        ):
            await socket.recv()
            with patch.object(server.api, "call", hold):
                for i in range(3):
                    await socket.send(
                        json.dumps({"jsonrpc": "2.0", "id": i, "method": "hold"})
                    )
                await started.wait()
                closing = asyncio.create_task(server.close())
                try:
                    await cleaning.wait()
                    for _ in range(2):
                        closing.cancel()
                        await asyncio.sleep(0)
                finally:
                    release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await closing
                self.assertIsNone(server.bound_port)
                self.assertEqual(server.api.session.phase, "stopped")

    async def test_client_request_limit_is_shared_across_batches_and_single_calls(
        self,
    ) -> None:
        server = WaveLinkWebSocketServer(
            WaveLinkAdapter(addresses=list), port=0, max_concurrent_requests=2
        )
        self.addAsyncCleanup(server.close)
        await server.start()
        active = peak = 0
        full = asyncio.Event()
        release = asyncio.Event()

        async def echo(method: str, params: Any) -> Any:
            nonlocal active, peak
            active += 1
            peak = max(active, peak)
            if active == 2:
                full.set()
            try:
                await release.wait()
                await asyncio.sleep(0)
                return params
            finally:
                active -= 1

        batch = [
            {"jsonrpc": "2.0", "id": i, "method": "echo", "params": [i]}
            for i in range(6)
        ]
        async with (
            asyncio.timeout(3),
            websockets.connect(f"ws://127.0.0.1:{server.bound_port}") as socket,
        ):
            await socket.recv()
            with patch.object(server.api, "call", echo):
                await socket.send(json.dumps(batch))
                await full.wait()
                await socket.send('{"jsonrpc":"2.0","id":6,"method":"echo"}')
                release.set()
                replies = [json.loads(await socket.recv()) for _ in range(2)]
                self.assertEqual(peak, 2)
                grouped = next(reply for reply in replies if isinstance(reply, list))
                self.assertEqual(
                    [r["result"] for r in grouped], [[i] for i in range(6)]
                )
                self.assertIn({"jsonrpc": "2.0", "id": 6, "result": None}, replies)

    async def test_starts_before_wave_link_and_reports_unavailable_session(
        self,
    ) -> None:
        with patch("examples.web_mixer.server.discover_addresses", return_value=[]):
            server = WaveLinkWebSocketServer(wavelink_host="localhost", port=0)
        self.addAsyncCleanup(server.close)
        async with asyncio.timeout(2):
            await server.start()
            response = await server.process_message(
                '[{"jsonrpc":"2.0","id":1,"method":"server.getStatus"},'
                '{"jsonrpc":"2.0","id":2,"method":"getChannels"}]'
            )
            assert isinstance(response, list)
            self.assertFalse(response[0]["result"]["connected"])
            self.assertEqual(response[0]["result"]["waveLinkHost"], "localhost")
            self.assertIsNone(response[0]["result"]["waveLinkPort"])
            self.assertEqual(response[1]["error"]["code"], -32001)
            await server.close()
            self.assertEqual(server.api.session.phase, "stopped")


class WaveLinkWebSocketServerTests(unittest.IsolatedAsyncioTestCase):
    async def _wave_link(self, socket: ServerConnection) -> None:
        self.upstream = socket
        reads = {
            "getApplicationInfo": {"appID": "EWL", "interfaceRevision": 3},
            "getChannels": {"channels": [{"id": "music", "level": 0.4}]},
            "getInputDevices": {"inputDevices": []},
            "getOutputDevices": {
                "mainOutput": {"outputDeviceId": "usb", "outputId": "headphones"},
                "outputDevices": [{"id": "usb", "outputs": [{"id": "headphones"}]}],
            },
            "getMixes": {"mixes": [{"id": "monitor"}]},
            "getSoundCategories": {"categories": []},
        }
        async for message in socket:
            request = json.loads(message)
            method, params = request["method"], request["params"]
            self.calls.append((method, params))
            response = {"jsonrpc": "2.0", "id": request["id"]}
            if method == "fail":
                response["error"] = {
                    "code": -32602,
                    "message": "rejected",
                    "data": {"field": "level"},
                }
            else:
                response["result"] = reads.get(method, params)
            await socket.send(json.dumps(response))

    async def asyncSetUp(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        upstream = await self.enterAsyncContext(
            websockets.serve(self._wave_link, "127.0.0.1", 0)
        )
        self.upstream_port = upstream.sockets[0].getsockname()[1]
        adapter = WaveLinkAdapter(
            addresses=lambda: [f"ws://127.0.0.1:{self.upstream_port}"],
            reconnect_initial_delay=0.01,
        )
        self.server = WaveLinkWebSocketServer(adapter, port=0)
        self.addAsyncCleanup(self.server.close)
        await self.server.start()
        await adapter.api.wait_until_ready(timeout=2)

    async def test_forwards_wave_link_rpc_and_preserves_id(self) -> None:
        response = await self.server.process_message(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": "web-1",
                    "method": "setChannel",
                    "params": {"id": "music", "level": 0.4},
                }
            )
        )

        self.assertEqual(
            response,
            {
                "jsonrpc": "2.0",
                "id": "web-1",
                "result": {"id": "music", "level": 0.4},
            },
        )
        self.assertEqual(
            self.calls,
            [
                ("getApplicationInfo", None),
                ("setChannel", {"id": "music", "level": 0.4}),
            ],
        )

    async def test_handles_output_update_and_rejects_bad_params_locally(self) -> None:
        direct = {"outputDeviceId": "usb", "outputId": "headphones"}
        response = await self.server.process_message(
            json.dumps(
                [
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "setOutputDevice",
                        "params": direct,
                    },
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "setChannel",
                        "params": {"level": "loud"},
                    },
                    {"jsonrpc": "2.0", "id": 3, "method": "setMix", "params": []},
                ]
            )
        )
        assert isinstance(response, list)
        self.assertEqual(response[0]["result"], {"mainOutput": direct})
        self.assertEqual(response[1]["error"]["code"], -32602)
        self.assertEqual(response[2]["error"]["code"], -32602)
        self.assertEqual(
            self.calls,
            [("getApplicationInfo", None), ("setOutputDevice", {"mainOutput": direct})],
        )

    async def test_refreshes_snapshot_and_preserves_wire_collections(self) -> None:
        response = await self.server.process_message(
            '{"jsonrpc":"2.0","id":1,"method":"server.refreshState"}'
        )
        assert isinstance(response, dict)
        snapshot = response["result"]
        self.assertEqual(snapshot["applicationInfo"]["interfaceRevision"], 3)
        self.assertEqual(snapshot["channels"], [{"id": "music", "level": 0.4}])
        self.assertEqual(snapshot["mixes"], [{"id": "monitor"}])
        self.assertEqual(snapshot["mainOutput"]["outputId"], "headphones")
        self.assertEqual(snapshot["outputDevices"][0]["id"], "usb")
        self.assertEqual(snapshot["inputDevices"], [])
        before = self.calls.copy()
        state = await self.server.process_message(
            '{"jsonrpc":"2.0","id":1,"method":"server.getState"}'
        )
        self.assertEqual(state, response)
        self.assertEqual(self.calls, before)
        results = await self.server.process_message(
            '[{"jsonrpc":"2.0","id":2,"method":"getSoundCategories"},'
            '{"jsonrpc":"2.0","id":3,"method":"extension","params":[1,2]}]'
        )
        assert isinstance(results, list)
        self.assertEqual(results[0]["result"], {"categories": []})
        self.assertEqual(results[1]["result"], [1, 2])

    async def test_supports_status_batch_notifications_and_errors(self) -> None:
        response = await self.server.process_message(
            json.dumps(
                [
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "server.getStatus",
                    },
                    {
                        "jsonrpc": "2.0",
                        "method": "notificationOnly",
                        "params": {},
                    },
                    {"jsonrpc": "2.0", "id": 2, "method": "fail"},
                ]
            )
        )

        assert isinstance(response, list)
        self.assertTrue(response[0]["result"]["connected"])
        self.assertEqual(response[0]["result"]["waveLinkHost"], "127.0.0.1")
        self.assertEqual(response[0]["result"]["waveLinkPort"], self.upstream_port)
        self.assertEqual(
            response[1],
            {
                "jsonrpc": "2.0",
                "id": 2,
                "error": {
                    "code": -32602,
                    "message": "rejected",
                    "data": {"field": "level"},
                },
            },
        )
        self.assertIn(("notificationOnly", {}), self.calls)

    async def test_reports_parse_and_unknown_server_method_errors(self) -> None:
        parse_error = await self.server.process_message("{")
        missing_method = await self.server.process_message(
            '{"jsonrpc":"2.0","id":7,"method":"server.missing"}'
        )

        assert isinstance(parse_error, dict)
        assert isinstance(missing_method, dict)
        self.assertEqual(parse_error["error"]["code"], -32700)
        self.assertEqual(missing_method["error"]["code"], -32601)

    async def test_real_websocket_receives_welcome_response_and_event(self) -> None:
        port = self.server.bound_port
        self.assertIsNotNone(port)
        async with websockets.connect(
            f"ws://127.0.0.1:{port}", origin=Origin("http://localhost:3000")
        ) as socket:
            welcome = json.loads(await socket.recv())
            self.assertEqual(welcome["method"], "server.connectionChanged")
            self.assertTrue(welcome["params"]["connected"])

            await socket.send('{"jsonrpc":"2.0","id":3,"method":"getChannels"}')
            response = json.loads(await socket.recv())
            self.assertEqual(response["id"], 3)
            self.assertEqual(
                response["result"], {"channels": [{"id": "music", "level": 0.4}]}
            )

            await self.upstream.send(
                '{"jsonrpc":"2.0","method":"channelChanged","params":{"id":"music"}}'
            )
            event = json.loads(await asyncio.wait_for(socket.recv(), timeout=1))
            self.assertEqual(event["method"], "channelChanged")
            self.assertEqual(event["params"], {"id": "music"})

    async def test_notifies_browser_after_restoring_subscriptions(self) -> None:
        subscription = {"focusedAppChanged": {"isEnabled": True}}
        async with (
            asyncio.timeout(3),
            websockets.connect(f"ws://127.0.0.1:{self.server.bound_port}") as socket,
        ):
            welcome = json.loads(await socket.recv())
            self.assertTrue(welcome["params"]["connected"])
            await socket.send(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "setSubscription",
                        "params": subscription,
                    }
                )
            )
            self.assertEqual(json.loads(await socket.recv())["result"], subscription)
            await self.upstream.close()
            disconnected = json.loads(await socket.recv())
            self.assertEqual(disconnected["method"], "server.connectionChanged")
            self.assertFalse(disconnected["params"]["connected"])
            while True:
                transition = json.loads(await socket.recv())
                self.assertEqual(transition["method"], "server.connectionChanged")
                if transition["params"]["connected"]:
                    break
            self.assertEqual(self.calls.count(("setSubscription", subscription)), 2)

    async def test_accepts_private_network_browser_origin_for_tablets(self) -> None:
        port = self.server.bound_port
        self.assertIsNotNone(port)
        async with websockets.connect(
            f"ws://127.0.0.1:{port}", origin=Origin("http://192.168.1.25:8765")
        ) as socket:
            welcome = json.loads(await socket.recv())
            self.assertEqual(welcome["method"], "server.connectionChanged")

    async def test_serves_bundled_web_client_and_rejects_missing_assets(self) -> None:
        port = self.server.bound_port
        self.assertIsNotNone(port)

        def fetch(path: str) -> tuple[int, str, bytes]:
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}{path}", timeout=1
                ) as response:
                    return (
                        response.status,
                        response.headers.get_content_type(),
                        response.read(),
                    )
            except urllib.error.HTTPError as exc:
                with exc:
                    return exc.code, exc.headers.get_content_type(), exc.read()

        index, missing = await asyncio.gather(
            asyncio.to_thread(fetch, "/"),
            asyncio.to_thread(fetch, "/missing.js"),
        )
        with patch(
            "mimetypes.guess_type", return_value=("application/javascript", None)
        ):
            script = await asyncio.to_thread(fetch, "/app.js")

        self.assertEqual(index[0:2], (200, "text/html"))
        self.assertIn(b"WAVELINK", index[2])
        self.assertEqual(script[0:2], (200, "text/javascript"))
        self.assertIn(b'sendRpc("setChannel"', script[2])
        for method in (
            b"setInputDevice",
            b"setOutputDevice",
            b"setMix",
            b"addToChannel",
            b"setPluginInfo",
            b"setSubscription",
        ):
            self.assertIn(method, script[2])
        self.assertEqual(missing[0], 404)


if __name__ == "__main__":
    unittest.main()
