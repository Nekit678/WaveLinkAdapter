from __future__ import annotations

import unittest
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import assert_type, get_args, get_origin, get_overloads, get_type_hints
from unittest.mock import Mock

from wavelink_adapter.api import Channel, WaveLinkAPI, WaveLinkEvent
from wavelink_adapter.protocol import NOTIFICATION_REGISTRY
from wavelink_adapter.runtime import RuntimePort


class APIStreamTests(unittest.IsolatedAsyncioTestCase):
    def test_stream_types_match_registered_callbacks(self) -> None:
        handlers = {}
        for signature in get_overloads(WaveLinkAPI.on_typed):
            hints = get_type_hints(signature)
            (payload,), _ = get_args(hints["handler"])
            for name in get_args(hints["method"]):
                handlers[name] = payload

        streams = {}
        for signature in get_overloads(WaveLinkAPI.stream_events):
            hints = get_type_hints(signature)
            self.assertIs(get_origin(hints["return"]), AsyncGenerator)
            payload, _ = get_args(hints["return"])
            for name in get_args(hints["method"]):
                streams[name] = payload

        self.assertCountEqual(streams, NOTIFICATION_REGISTRY)
        self.assertEqual(streams, handlers)

    async def test_literal_and_dynamic_streams_preserve_close(self) -> None:
        closed: list[str] = []

        async def changes(
            method: str, *, queue_size: int
        ) -> AsyncGenerator[WaveLinkEvent, None]:
            try:
                self.assertEqual(queue_size, 3)
                if method == "channelChanged":
                    yield Channel("mic")
                else:
                    yield [Channel("mic")]
            finally:
                closed.append(method)

        port = Mock(spec_set=RuntimePort)
        port.stream_events.side_effect = changes
        api = WaveLinkAPI(port)
        single = api.stream_events("channelChanged", queue_size=3)
        assert_type(single, AsyncGenerator[Channel, None])
        async with aclosing(single):
            self.assertEqual(await anext(single), Channel("mic"))
        self.assertEqual(closed, ["channelChanged"])

        collection = api.stream_events("channelsChanged", queue_size=3)
        assert_type(collection, AsyncGenerator[list[Channel], None])
        async with aclosing(collection):
            self.assertEqual(await anext(collection), [Channel("mic")])

        dynamic = api.stream_events(closed[-1], queue_size=3)
        assert_type(dynamic, AsyncGenerator[WaveLinkEvent, None])
        async with aclosing(dynamic):
            self.assertEqual(await anext(dynamic), [Channel("mic")])
        self.assertEqual(
            closed, ["channelChanged", "channelsChanged", "channelsChanged"]
        )
