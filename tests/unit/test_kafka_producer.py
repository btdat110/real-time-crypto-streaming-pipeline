import json

from producer.config import load_settings
from producer.kafka_producer import TradeProducer, build_producer_config
from producer.main import Pipeline
from producer.schemas import TradeEvent

SETTINGS = load_settings({"KAFKA_TRADES_TOPIC": "trades", "KAFKA_DLQ_TOPIC": "dlq"})


class FakeMessage:
    def __init__(self, topic, key):
        self._topic, self._key = topic, key

    def topic(self):
        return self._topic

    def key(self):
        return self._key


class FakeProducer:
    """Records produce() calls; can simulate a full local queue."""

    def __init__(self, buffer_errors=0):
        self.messages = []
        self.callbacks = []
        self.buffer_errors = buffer_errors
        self.polls = 0

    def produce(self, topic, value, key=None, on_delivery=None):
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        self.messages.append((topic, key, value))
        self.callbacks.append((on_delivery, FakeMessage(topic, key)))

    def poll(self, timeout=0):
        self.polls += 1
        return 0

    def flush(self, timeout=0):
        return 0


def event(trade_id=1, symbol="ETHUSDT"):
    return TradeEvent(
        symbol=symbol,
        trade_id=trade_id,
        price="3200.5",
        quantity="0.1",
        event_time_ms=1_765_000_000_001,
        trade_time_ms=1_765_000_000_000,
        is_buyer_maker=False,
        ingestion_time_ms=1_765_000_000_050,
    )


def test_config_enables_idempotence_and_java_compatible_partitioning():
    config = build_producer_config(SETTINGS)

    assert config["enable.idempotence"] is True
    assert config["acks"] == "all"
    assert config["partitioner"] == "murmur2_random"


def test_trade_is_keyed_by_symbol():
    fake = FakeProducer()
    producer = TradeProducer(SETTINGS, fake)

    producer.send_trade(event(symbol="SOLUSDT"))

    topic, key, value = fake.messages[0]
    assert (topic, key) == ("trades", b"SOLUSDT")
    assert json.loads(value)["symbol"] == "SOLUSDT"
    assert producer.stats.sent == 1


def test_full_queue_waits_and_retries_instead_of_dropping():
    fake = FakeProducer(buffer_errors=3)
    producer = TradeProducer(SETTINGS, fake)

    producer.send_trade(event())

    assert len(fake.messages) == 1
    assert fake.polls == 3


def test_delivery_callbacks_update_stats():
    fake = FakeProducer()
    producer = TradeProducer(SETTINGS, fake)
    producer.send_trade(event(1))
    producer.send_trade(event(2))

    (ok_cb, ok_msg), (fail_cb, fail_msg) = fake.callbacks
    ok_cb(None, ok_msg)

    class Err:
        def str(self):
            return "Broker: Not enough in-sync replicas"

    fail_cb(Err(), fail_msg)

    assert (producer.stats.delivered, producer.stats.failed) == (1, 1)


def test_pipeline_routes_valid_invalid_and_control_messages():
    fake = FakeProducer()
    pipeline = Pipeline(SETTINGS, TradeProducer(SETTINGS, fake))
    valid = json.dumps(
        {
            "stream": "btcusdt@trade",
            "data": {
                "e": "trade",
                "E": 1_765_000_000_001,
                "s": "BTCUSDT",
                "t": 5,
                "p": "1.0",
                "q": "2.0",
                "T": 1_765_000_000_000,
                "m": False,
                "M": True,
            },
        }
    )

    pipeline.handle(valid)
    pipeline.handle("not json")
    pipeline.handle('{"result": null, "id": 1}')

    topics = [topic for topic, _, _ in fake.messages]
    assert topics == ["trades", "dlq"]
    dlq_payload = json.loads(fake.messages[1][2])
    assert dlq_payload["raw_payload"] == "not json"
    assert fake.messages[1][1] is None
    stats = pipeline.producer.stats
    assert (stats.sent, stats.dead_lettered, stats.skipped) == (1, 1, 1)


def test_pipeline_sends_trades_ahead_of_its_clock_and_counts_them(monkeypatch):
    # The local clock is 20 minutes behind the exchange (Docker VM after sleep).
    exchange_ms = 1_765_000_000_000
    monkeypatch.setattr("producer.main.now_ms", lambda: exchange_ms - 20 * 60 * 1000)
    fake = FakeProducer()
    producer = TradeProducer(SETTINGS, fake)
    pipeline = Pipeline(SETTINGS, producer)
    message = {
        "e": "trade",
        "E": exchange_ms,
        "s": "BTCUSDT",
        "t": 5,
        "p": "1.0",
        "q": "2.0",
        "T": exchange_ms - 1,
        "m": False,
    }

    pipeline.handle(json.dumps({"stream": "btcusdt@trade", "data": message}))
    pipeline.handle(json.dumps({"stream": "btcusdt@trade", "data": {**message, "t": 6}}))

    assert [topic for topic, _, _ in fake.messages] == ["trades", "trades"]
    assert producer.stats.clock_behind == 2
    assert producer.stats.dead_lettered == 0
