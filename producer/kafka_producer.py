"""Kafka producer for trade events and dead letters."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import KafkaError, Message, Producer

from producer.config import Settings
from producer.schemas import TradeEvent

logger = logging.getLogger(__name__)


def build_producer_config(settings: Settings) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": f"binance-trade-producer-{settings.source}",
        # Idempotence gives each message a producer id and sequence number, so
        # the broker drops the copy when a retry resends a message that was
        # already written. It requires acks=all and at most 5 in-flight
        # requests per connection, which librdkafka enforces.
        "enable.idempotence": True,
        "acks": "all",
        # Retries happen inside librdkafka until delivery.timeout.ms runs out;
        # after that the delivery callback reports the error.
        "delivery.timeout.ms": 120_000,
        "retry.backoff.ms": 200,
        "retry.backoff.max.ms": 5_000,
        # Wait up to 20 ms to fill a batch: a little latency for far fewer requests.
        "linger.ms": 20,
        "compression.type": "lz4",
        # librdkafka hashes keys with CRC32 by default, the Java client with
        # murmur2. murmur2_random makes a key land on the same partition as it
        # would from a Java/Spark producer.
        "partitioner": "murmur2_random",
        # Bound memory if Kafka is down: produce() raises BufferError when full.
        "queue.buffering.max.messages": 100_000,
        "error_cb": _on_client_error,
    }


def _on_client_error(err: KafkaError) -> None:
    # Called for client-wide problems such as "all brokers down". librdkafka
    # keeps retrying; a fatal error means the producer must be recreated.
    level = logging.CRITICAL if err.fatal() else logging.WARNING
    logger.log(level, "Kafka client error", extra={"error": err.str(), "fatal": err.fatal()})


class _ProducerLike(Protocol):
    def produce(self, topic: str, value: bytes, key: bytes | None = ..., on_delivery: Any = ...) -> None: ...
    def poll(self, timeout: float = ...) -> int: ...
    def flush(self, timeout: float = ...) -> int: ...


@dataclass
class ProducerStats:
    sent: int = 0
    delivered: int = 0
    failed: int = 0
    dead_lettered: int = 0
    skipped: int = 0
    # Trades stamped by Binance well after the local clock: the local clock is behind.
    clock_behind: int = 0


class TradeProducer:
    def __init__(self, settings: Settings, producer: _ProducerLike | None = None) -> None:
        self._settings = settings
        self._producer: _ProducerLike = producer or Producer(build_producer_config(settings))
        self.stats = ProducerStats()

    def send_trade(self, event: TradeEvent) -> None:
        # Key = symbol: every trade of a symbol goes to one partition, which
        # keeps them in order relative to each other.
        self._produce(self._settings.trades_topic, event.key, event.to_json_bytes())
        self.stats.sent += 1

    def send_dead_letter(self, payload: bytes) -> None:
        self._produce(self._settings.dlq_topic, None, payload)
        self.stats.dead_lettered += 1

    def poll(self, timeout: float = 0.0) -> int:
        """Serve delivery callbacks. Must be called regularly."""
        return self._producer.poll(timeout)

    def flush(self, timeout: float) -> int:
        """Wait for outstanding messages. Returns how many are still undelivered."""
        return self._producer.flush(timeout)

    def _produce(self, topic: str, key: bytes | None, value: bytes) -> None:
        while True:
            try:
                self._producer.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
                return
            except BufferError:
                # Local queue is full (Kafka slow or down). Block briefly while
                # serving callbacks, which frees space, then try again. This
                # pushes back on the WebSocket reader instead of dropping data.
                logger.warning("Producer queue full, waiting", extra={"topic": topic})
                self._producer.poll(0.5)

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.stats.failed += 1
            logger.error(
                "Delivery failed",
                extra={"topic": msg.topic(), "key": _decode(msg.key()), "error": err.str()},
            )
        else:
            self.stats.delivered += 1


def _decode(value: bytes | None) -> str | None:
    return value.decode("utf-8", "replace") if value is not None else None
