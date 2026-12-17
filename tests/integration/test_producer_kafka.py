"""Round trip through the real Kafka broker of the Compose stack.

Run with `make test-integration`; the test container joins the Compose network.
"""

import json
import os
import time
import uuid

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from producer.config import load_settings
from producer.kafka_producer import TradeProducer
from producer.main import Pipeline
from producer.sample_generator import SampleTradeGenerator

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = os.environ.get("KAFKA_TRADES_TOPIC", "crypto.trades.raw")
DLQ = os.environ.get("KAFKA_DLQ_TOPIC", "crypto.trades.dlq")


def java_murmur2_partition(key: bytes, partitions: int) -> int:
    """Kafka's Java DefaultPartitioner: toPositive(murmur2(key)) % partitions."""
    seed, m, r = 0x9747B28C, 0x5BD1E995, 24
    length = len(key)
    h = (seed ^ length) & 0xFFFFFFFF
    for i in range(0, length - length % 4, 4):
        k = int.from_bytes(key[i : i + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    tail = length % 4
    if tail:
        rest = key[length - tail :]
        if tail >= 3:
            h ^= rest[2] << 16
        if tail >= 2:
            h ^= rest[1] << 8
        h ^= rest[0]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return (h & 0x7FFFFFFF) % partitions


def end_offsets(topic: str) -> dict[int, int]:
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"it-{uuid.uuid4()}"})
    try:
        metadata = consumer.list_topics(topic, timeout=10)
        offsets = {}
        for partition in metadata.topics[topic].partitions:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            offsets[partition] = high
        return offsets
    finally:
        consumer.close()


def read_from(topic: str, start: dict[int, int], expected: int) -> list:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"it-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    consumer.assign([TopicPartition(topic, p, o) for p, o in start.items()])
    messages = []
    deadline = time.monotonic() + 30
    try:
        while len(messages) < expected and time.monotonic() < deadline:
            batch = consumer.consume(num_messages=500, timeout=1.0)
            messages.extend(m for m in batch if m.error() is None)
    finally:
        consumer.close()
    return messages


@pytest.fixture(scope="module")
def topic_partitions() -> int:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    metadata = admin.list_topics(TOPIC, timeout=10)
    return len(metadata.topics[TOPIC].partitions)


def test_sample_events_round_trip_with_symbol_keys(topic_partitions):
    settings = load_settings(
        {"KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP, "KAFKA_TRADES_TOPIC": TOPIC, "KAFKA_DLQ_TOPIC": DLQ}
    )
    trades_start, dlq_start = end_offsets(TOPIC), end_offsets(DLQ)
    pipeline = Pipeline(settings, TradeProducer(settings))
    generator = SampleTradeGenerator(
        settings.symbols, seed=7, start_time_ms=1_765_000_000_000, events_per_second=100, invalid_rate=0.05
    )

    for _ in range(300):
        pipeline.handle(generator.next_message())
    assert pipeline.producer.flush(30) == 0
    stats = pipeline.producer.stats
    assert stats.failed == 0
    assert stats.delivered == stats.sent + stats.dead_lettered

    trades = read_from(TOPIC, trades_start, stats.sent)
    dead = read_from(DLQ, dlq_start, stats.dead_lettered)

    assert len(trades) == stats.sent
    assert len(dead) == stats.dead_lettered > 0
    for message in trades:
        payload = json.loads(message.value())
        assert message.key().decode() == payload["symbol"]
        # Same partition the Java client (and so Spark) would pick for this key.
        assert message.partition() == java_murmur2_partition(message.key(), topic_partitions)
    for message in dead:
        assert "raw_payload" in json.loads(message.value())
