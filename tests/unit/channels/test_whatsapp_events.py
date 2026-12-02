# -*- coding: utf-8 -*-
"""WebSocket event subscription tests against a local server."""

import asyncio
import json

from websockets.asyncio.server import serve

from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.events import (
    WahaEventStream,
    decode_event,
)


def test_decode_event_ignores_values_that_are_not_events():
    assert decode_event("not json") is None
    assert decode_event(json.dumps([1, 2])) is None
    assert decode_event(json.dumps({"payload": {}})) is None
    assert decode_event(json.dumps({"event": "message"})) == {
        "event": "message",
    }


async def test_stream_reconnects_after_the_server_closes():
    seen = []
    enough = asyncio.Event()

    async def handler(socket):
        await socket.send(
            json.dumps({"event": "message", "payload": {"n": len(seen)}}),
        )
        await socket.close()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]

        async def on_event(event):
            seen.append(event)
            if len(seen) >= 2:
                enough.set()

        stream = WahaEventStream(
            f"ws://127.0.0.1:{port}/ws?session=default",
            on_event,
            max_backoff_seconds=5,
        )
        task = asyncio.create_task(stream.run())
        try:
            await asyncio.wait_for(enough.wait(), 15)
        finally:
            stream.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert [event["payload"]["n"] for event in seen[:2]] == [0, 1]


async def test_stop_ends_the_loop_without_a_connection():
    stream = WahaEventStream("ws://127.0.0.1:1/ws", lambda event: None)
    stream.stop()
    task = asyncio.create_task(stream.run())
    await asyncio.wait_for(task, 5)
    assert task.done()
