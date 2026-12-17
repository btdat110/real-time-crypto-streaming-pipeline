"""Binance WebSocket client with automatic reconnection."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import AsyncIterator

import websockets
from websockets.asyncio.client import ClientConnection

logger = logging.getLogger(__name__)


def backoff_delay(attempt: int, initial_s: float, max_s: float, rng: random.Random) -> float:
    """Exponential backoff with "equal jitter": a delay between half and all of
    min(max_s, initial_s * 2**attempt).

    The jitter spreads reconnects out, so many clients dropped by the same
    outage do not all reconnect in the same second. Keeping at least half of
    the delay avoids reconnecting instantly, which full jitter can do.
    """
    ceiling = min(max_s, initial_s * (2 ** min(attempt, 32)))
    return rng.uniform(ceiling / 2, ceiling)


class BinanceTradeStream:
    """Yields raw messages from a Binance combined stream and reconnects on
    failure until `close()` is called.

    Binance has no replay for the trade stream: trades that happen while we
    are disconnected are never received. The gap is logged so it can be
    measured; backfilling it from the REST API is listed as future work.
    """

    def __init__(
        self,
        url: str,
        initial_delay_s: float,
        max_delay_s: float,
        reset_after_s: float,
        rng: random.Random | None = None,
    ) -> None:
        self._url = url
        self._initial_delay_s = initial_delay_s
        self._max_delay_s = max_delay_s
        self._reset_after_s = reset_after_s
        self._rng = rng or random.Random()
        self._closing = asyncio.Event()
        self._ws: ClientConnection | None = None
        self.reconnects = 0

    async def close(self) -> None:
        self._closing.set()
        if self._ws is not None:
            await self._ws.close()

    async def messages(self) -> AsyncIterator[str]:
        attempt = 0
        disconnected_at: float | None = None

        while not self._closing.is_set():
            connected_at: float | None = None
            try:
                # The server pings every 20 s and the library answers. Our own
                # pings detect a dead TCP connection that never sends a close.
                async with websockets.connect(
                    self._url,
                    open_timeout=10,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_size=2**20,
                ) as ws:
                    self._ws = ws
                    connected_at = time.monotonic()
                    logger.info(
                        "WebSocket connected",
                        extra={
                            "url": self._url,
                            "reconnects": self.reconnects,
                            "gap_seconds": None
                            if disconnected_at is None
                            else round(connected_at - disconnected_at, 3),
                        },
                    )
                    async for message in ws:
                        yield message if isinstance(message, str) else message.decode("utf-8", "replace")
                if not self._closing.is_set():
                    # Binance closes every connection after 24 h; that also lands here.
                    logger.warning("WebSocket closed by server", extra={"close_code": ws.close_code})
            except (TimeoutError, OSError, websockets.exceptions.WebSocketException) as exc:
                logger.warning(
                    "WebSocket connection failed",
                    extra={"error": f"{type(exc).__name__}: {exc}"},
                )
            finally:
                self._ws = None

            if self._closing.is_set():
                break

            disconnected_at = time.monotonic()
            if connected_at is not None and disconnected_at - connected_at >= self._reset_after_s:
                attempt = 0
            delay = backoff_delay(attempt, self._initial_delay_s, self._max_delay_s, self._rng)
            attempt += 1
            self.reconnects += 1
            logger.info("Reconnecting", extra={"attempt": attempt, "delay_s": round(delay, 2)})
            # Sleep, but wake up immediately if shutdown is requested.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._closing.wait(), timeout=delay)

        logger.info("WebSocket stream stopped")
