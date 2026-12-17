"""Round trip through the real Kafka broker of the Compose stack.

Run with `make test-integration`; the test container joins the Compose network.
The test creates its own temporary topics: writing test data into the real
trades topic would feed fake trades into the running Spark job and its outputs.
"""

import json
import os
import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from producer.config import load_settings
from producer.kafka_producer import TradeProducer
from producer.main import Pipeline
from producer.sample_generator import SampleTradeGenerator

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
PARTITIONS = int(os.environ.get("KAFKA_TRADES_PARTITIONS", "6"))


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


def wait_until_readable(names: list[str], timeout_s: float = 30) -> None:
    """Block until offsets of every partition can be read.

    create_topics returns once the controller accepted the topics, and metadata
    may already name a leader, but the broker can still answer
    NOT_LEADER_FOR_PARTITION for a short while until it has applied the change.
    Reading the offsets is the check that actually matters to the test.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            for name in names:
                end_offsets(name)
            return
        except KafkaException as exc:
            if not exc.args[0].retriable() and exc.args[0].code() != KafkaError.NOT_LEADER_FOR_PARTITION:
                raise
            if time.monotonic() > deadline:
                raise TimeoutError(f"Topics {names} not readable after {timeout_s}s") from exc
            time.sleep(0.2)


@pytest.fixture
def topics():
    """Temporary trades and DLQ topics, deleted after the test."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    suffix = uuid.uuid4().hex[:8]
    trades, dlq = f"it.trades.{suffix}", f"it.dlq.{suffix}"
    futures = admin.create_topics(
        [NewTopic(trades, num_partitions=PARTITIONS), NewTopic(dlq, num_partitions=1)]
    )
    for future in futures.values():
        future.result(timeout=30)
    wait_until_readable([trades, dlq])
    yield trades, dlq
    for future in admin.delete_topics([trades, dlq]).values():
        future.result(timeout=30)


def test_sample_events_round_trip_with_symbol_keys(topics):
    trades_topic, dlq_topic = topics
    settings = load_settings(
        {
            "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
            "KAFKA_TRADES_TOPIC": trades_topic,
            "KAFKA_DLQ_TOPIC": dlq_topic,
        }
    )
    trades_start, dlq_start = end_offsets(trades_topic), end_offsets(dlq_topic)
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

    trades = read_from(trades_topic, trades_start, stats.sent)
    dead = read_from(dlq_topic, dlq_start, stats.dead_lettered)

    assert len(trades) == stats.sent
    assert len(dead) == stats.dead_lettered > 0
    for message in trades:
        payload = json.loads(message.value())
        assert message.key().decode() == payload["symbol"]
        # Same partition the Java client (and so Spark) would pick for this key.
        assert message.partition() == java_murmur2_partition(message.key(), PARTITIONS)
    for message in dead:
        assert "raw_payload" in json.loads(message.value())
