"""Entry point: read trades from Binance (or the offline generator) and publish
them to Kafka. Run with `python -m producer.main`."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
import time
from pathlib import Path

from producer.config import ConfigError, Settings, load_settings
from producer.kafka_producer import TradeProducer
from producer.logging_setup import configure_logging
from producer.sample_generator import SampleTradeGenerator
from producer.schemas import InvalidEventError, dead_letter, parse_trade
from producer.websocket_client import BinanceTradeStream

logger = logging.getLogger("producer")

FLUSH_TIMEOUT_S = 30.0
# Binance stamps a trade before we receive it, so a trade more than this far
# ahead of our clock means our clock is behind. Such trades are still sent:
# the exchange's timestamp is the event time, the local clock only affects
# ingestion_time. The count is reported so the skew is visible.
CLOCK_BEHIND_WARNING_MS = 60 * 1000


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class Pipeline:
    def __init__(self, settings: Settings, producer: TradeProducer) -> None:
        self.settings = settings
        self.producer = producer
        self.stop = asyncio.Event()
        self._last_delivered_seen = 0

    def handle(self, raw: str) -> None:
        """Validate one source message and route it to the trades topic or the DLQ."""
        received_ms = now_ms()
        try:
            event = parse_trade(raw, self.settings.symbols, received_ms)
        except InvalidEventError as exc:
            logger.warning("Invalid message sent to DLQ", extra={"error": str(exc)})
            self.producer.send_dead_letter(dead_letter(raw, str(exc), received_ms))
            return
        if event is None:
            self.producer.stats.skipped += 1
            return
        if event.event_time_ms - received_ms > CLOCK_BEHIND_WARNING_MS:
            stats = self.producer.stats
            if stats.clock_behind == 0:
                logger.warning(
                    "Local clock is behind the exchange; check the host or Docker VM clock",
                    extra={"behind_ms": event.event_time_ms - received_ms},
                )
            stats.clock_behind += 1
        self.producer.send_trade(event)

    async def poll_loop(self) -> None:
        """Serves delivery callbacks and refreshes the health-check heartbeat."""
        heartbeat = Path(self.settings.heartbeat_file)
        while not self.stop.is_set():
            self.producer.poll(0)
            # The heartbeat only moves when Kafka confirmed new deliveries, so
            # the container turns unhealthy if either the source or Kafka stalls.
            delivered = self.producer.stats.delivered
            if delivered > self._last_delivered_seen:
                heartbeat.touch()
                self._last_delivered_seen = delivered
            await asyncio.sleep(0.1)

    async def stats_loop(self) -> None:
        previous_sent, previous_time = 0, time.monotonic()
        while not self.stop.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), timeout=self.settings.stats_interval_s)
            stats, elapsed = self.producer.stats, time.monotonic() - previous_time
            logger.info(
                "Producer stats",
                extra={
                    "sent": stats.sent,
                    "delivered": stats.delivered,
                    "failed": stats.failed,
                    "dead_lettered": stats.dead_lettered,
                    "skipped": stats.skipped,
                    "clock_behind": stats.clock_behind,
                    "messages_per_second": round((stats.sent - previous_sent) / elapsed, 2),
                },
            )
            previous_sent, previous_time = stats.sent, time.monotonic()

    async def run_binance(self) -> None:
        stream = BinanceTradeStream(
            self.settings.stream_url,
            self.settings.reconnect_initial_delay_s,
            self.settings.reconnect_max_delay_s,
            self.settings.reconnect_reset_after_s,
        )

        async def close_on_stop() -> None:
            await self.stop.wait()
            await stream.close()

        closer = asyncio.create_task(close_on_stop())
        try:
            async for raw in stream.messages():
                self.handle(raw)
        finally:
            closer.cancel()

    async def run_sample(self) -> None:
        generator = SampleTradeGenerator(
            symbols=self.settings.symbols,
            seed=self.settings.sample_seed,
            start_time_ms=now_ms(),
            events_per_second=self.settings.sample_events_per_second,
            duplicate_rate=self.settings.sample_duplicate_rate,
            late_rate=self.settings.sample_late_rate,
            invalid_rate=self.settings.sample_invalid_rate,
        )
        interval = 1.0 / self.settings.sample_events_per_second
        limit = self.settings.sample_max_events
        produced = 0
        next_tick = time.monotonic()
        while not self.stop.is_set() and (limit == 0 or produced < limit):
            self.handle(generator.next_message())
            produced += 1
            # Schedule against an absolute clock so the rate does not drift.
            next_tick += interval
            delay = next_tick - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
        logger.info("Sample generator finished", extra={"messages": produced})


async def run(settings: Settings) -> int:
    pipeline = Pipeline(settings, TradeProducer(settings))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, pipeline.stop.set)

    logger.info(
        "Producer starting",
        extra={
            "source": settings.source,
            "symbols": list(settings.symbols),
            "topic": settings.trades_topic,
            "dlq_topic": settings.dlq_topic,
        },
    )
    background = [asyncio.create_task(pipeline.poll_loop()), asyncio.create_task(pipeline.stats_loop())]
    try:
        if settings.source == "binance":
            await pipeline.run_binance()
        else:
            await pipeline.run_sample()
    finally:
        pipeline.stop.set()
        await asyncio.gather(*background, return_exceptions=True)
        # Graceful shutdown: give in-flight messages a chance to be delivered
        # before exiting, otherwise anything still in the local queue is lost.
        remaining = pipeline.producer.flush(FLUSH_TIMEOUT_S)
        stats = pipeline.producer.stats
        logger.info(
            "Producer stopped",
            extra={
                "sent": stats.sent,
                "delivered": stats.delivered,
                "failed": stats.failed,
                "dead_lettered": stats.dead_lettered,
                "undelivered_after_flush": remaining,
            },
        )
    return 1 if remaining or pipeline.producer.stats.failed else 0


def main() -> None:
    try:
        settings = load_settings()
    except ConfigError as exc:
        configure_logging()
        logger.critical("Invalid configuration", extra={"error": str(exc)})
        sys.exit(2)
    configure_logging(settings.log_level)
    sys.exit(asyncio.run(run(settings)))


if __name__ == "__main__":
    main()
