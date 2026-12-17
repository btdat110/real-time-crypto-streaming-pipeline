"""Reconnection behaviour against a real local WebSocket server."""

import asyncio
import random

from websockets.asyncio.server import serve

from producer.websocket_client import BinanceTradeStream


async def _collect(stream: BinanceTradeStream, count: int, timeout: float = 10) -> list[str]:
    received = []

    async def consume():
        async for message in stream.messages():
            received.append(message)
            if len(received) == count:
                await stream.close()

    await asyncio.wait_for(consume(), timeout)
    return received


def test_reconnects_after_server_drops_the_connection():
    connections = 0

    async def handler(ws):
        nonlocal connections
        connections += 1
        await ws.send(f"conn{connections}-a")
        await ws.send(f"conn{connections}-b")
        # Drop the client abruptly, like a network failure or Binance's 24 h limit.
        await ws.close(code=1001)

    async def scenario():
        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            stream = BinanceTradeStream(
                f"ws://127.0.0.1:{port}", 0.01, 0.05, reset_after_s=60, rng=random.Random(0)
            )
            return await _collect(stream, 6), stream.reconnects

    messages, reconnects = asyncio.run(scenario())

    assert messages == ["conn1-a", "conn1-b", "conn2-a", "conn2-b", "conn3-a", "conn3-b"]
    assert reconnects == 2


def test_keeps_retrying_while_the_server_is_unreachable():
    async def scenario():
        # Nothing listens on this port yet: every attempt fails until the server starts.
        probe = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
        port = probe.sockets[0].getsockname()[1]
        probe.close()
        await probe.wait_closed()

        stream = BinanceTradeStream(f"ws://127.0.0.1:{port}", 0.01, 0.05, 60, random.Random(0))

        async def start_server_later():
            await asyncio.sleep(0.3)

            async def handler(ws):
                await ws.send("hello")
                await ws.wait_closed()

            return await serve(handler, "127.0.0.1", port)

        server_task = asyncio.create_task(start_server_later())
        messages = await _collect(stream, 1)
        server = await server_task
        server.close()
        await server.wait_closed()
        return messages, stream.reconnects

    messages, reconnects = asyncio.run(scenario())

    assert messages == ["hello"]
    assert reconnects >= 3


def test_close_interrupts_the_backoff_sleep():
    async def scenario():
        stream = BinanceTradeStream("ws://127.0.0.1:9", 30, 60, 60, random.Random(0))
        consumer = asyncio.create_task(_collect(stream, 1, timeout=5))
        await asyncio.sleep(0.2)  # first attempt fails, now sleeping >= 15 s
        await stream.close()
        return await consumer

    assert asyncio.run(scenario()) == []
